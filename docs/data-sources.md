# Choosing a data source in DBLayer 7.0

This guide describes the 7.0 design. The declarations below target 7.0. For the released 6.x syntax, see [Describing models](models.md).

**Compiler status.** The generator accepts unused declarations such as `source :catalog, adapter: :rest, auth: :none`.
Put the name before both options. Choose `:graphql` or `:rest` and `:none` or `:bearer`. Each name must be unique across all input files.
The declaration alone selects no endpoint or credentials. The compiler still rejects model option `source:` and `storage: :replica`.
Examples that bind a model cannot compile yet. Removing the binding loses the distinction between public and private data.

The 7.0 design checks every declaration, including unused sources. An unused GraphQL declaration beside a local model needs no schema or query.
Binding a model or operation to GraphQL requires the pinned schema for that source.

Do not add source names by editing the compiled descriptor. In a Rust host check, the development reader opened a device model with an unrecognized `source` string.
It also opened a separate database with an unrecognized top-level `sources` string. Both allowed local writes and reads. Successful open alone cannot verify a source binding.

Choose where values live, who can see them and how updates arrive. A single database can store local history, a remote catalog and short-lived UI state together. Each operation has one source.

Before changing fields or keys on an installed database, check the [upgrade evidence](../PLAN-7.md#acceptance-checkpoint). A valid declaration alone gives no guarantee about existing rows.

For local models, omitting `partition` means `:device`. Accounts using the same database share those rows. Choose `partition: :account` for one account or `partition: :subject` for one delegated profile. Use a symbol once. The compiler records the scope without an identity.

Keep partition declarations out of deployed schemas until the reader, storage and upgrade checks pass together. An older reader can ignore the scope. Changing scope on a populated model requires a migration that identifies the owner of every affected row. The current login cannot establish ownership of earlier rows.

The compiled descriptor must be a JSON object. Each entry in `models` must also be an object. An array of field values in declaration order returns `Invalid`, even after a valid model.

The development reader accepts an explicit `partition` only as the string `device`, `account` or `subject`. Invalid values and repeated partition members return `Invalid` at open. A compiled local model missing this member can still open. Only the source declaration permits omission by design. A successful open does not prove that the database isolates accounts.

Without session ports, direct reads of explicitly scoped account and subject models return `NoSession`. This includes missing IDs, cached misses and empty queries. A saved login cannot authorize a read on its own. Device rows remain readable in this setup.

**Development limitation.** On the 7.0 branch, reopening a signed database without session ports exposed a cached GraphQL row in an offline host check. Keep public and signed data in separate databases until [replica isolation is verified](../PLAN-7.md).

Keep the original credential store attached when reopening a signed database. Connecting an empty store can trigger a reset and prevent later recovery with the original store.

Opening a database cannot establish who owns a stored row. A login alone cannot authorize a delegated profile. Do not change a populated model's partition. Opening the changed declaration can still succeed and a schema change can leave the original row unavailable.

## Access rules for 7.0

Declare public and account sources separately even when they share an endpoint. For example, a public catalog and a private inbox can both contain item 7. A public lookup searches only the catalog. A missing catalog item returns an empty result. An inbox lookup without the corresponding account returns `NoSession` for both present and absent items.

Each account uses its own credential slot. A login in one slot grants no access to another. If an optional inbox link is part of a catalog query, the whole query requires inbox access. Omit the link from the request to read the catalog independently. A missing authorized item and a missing permission have different outcomes.

An interrupted token refresh keeps the original account readable offline when its committed credential still verifies. A replacement token alone cannot restore that access. To change accounts, complete logout or reset before starting the next login.

| Need | Storage | Source | After restart |
| --- | --- | --- | --- |
| History and preferences | Local | None | Committed edits remain |
| Typing indicators and transient filters | Memory | None or a read source | Empty |
| An offline catalog or inbox | Replica | REST, GraphQL or custom | Last committed data remains |
| A one-time lookup | No model | Direct read | No saved result |

## Start offline

Give the database a file path if any model needs persistent storage. Without a path, opening a durable model fails with `Config(InvalidRequest)`. The library never silently converts saved history to temporary data. You can correct the configuration and open again with the same opener.

For a temporary workspace, declare only memory models and omit the path. You can write and read local values until the database closes. Closing discards these values.

A local model needs no network configuration. A unique key lets concurrent saves update the same entry. A local upsert changes only the supplied fields. A volatile entry expires independently of disk data.

Omit a field to keep its value. Send an explicit null to clear a nullable field. Both results survive reopening the file. Temporary activity in the same database starts empty on every open.

```ruby
model Bookmark, storage: :local do
  attribute :articleId, :id
  attribute :position, :int
  unique :articleId
end

model Activity, storage: :memory, expires_in: 30.seconds do
  attribute :label, :string
end
```

In the 7.0 design, a memory model without a source defaults to the device partition.
A valid unused GraphQL declaration with bearer authentication needs no schema or query in this case.
It leaves the published models and operations unchanged.
The development compiler accepts the declaration without a partition but rejects an explicit `partition: :device`.
Omitting the option lets the declaration compile. That check alone does not establish which rows a reader can access.

Supply a database file path if any model stores local data permanently or keeps a persistent replica. Omitting it returns Config(InvalidRequest), even if all other models use memory. Retry on the same opener with a file path. Memory-only models and direct operations without stored models can omit the path. Keep persistent files and pending uploads outside volatile models.

Use a filesystem path. DBLayer rejects SQLite `file:` URIs before opening a database, even for memory-only models. An empty string and the special name `:memory:` cannot select durable storage. A file named `:memory:` inside a directory still denotes a literal file when you supply its full path.

### Device attachments

The 7.0 design keeps a device attachment with its row across account resets. After attachment, the design requires no further access to the original file. Request the file again by row and field. Use the returned path. Never persist a previous path as the identity of an attachment.

**Keep the original file during development.** After a signed reset, the host check could not retrieve either device attachment. Missing metadata does not establish whether the bytes survived. See [attachment checks](recovery-7.md#reset-and-restored-copies).

## Keep readable list items

Object lists reject malformed elements by default. Choose `on_invalid: :drop` only when the parent remains useful without those elements. If items 1 and 3 of a five-item list fail decoding, the parent keeps items 0, 2 and 4 in order. Each issue identifies the field and original zero-based position without including the rejected value. The policy cannot repair a malformed list container or a missing required parent field.

## Read a REST collection

Bind the source name to its HTTPS address when opening the database. Keep credentials out of model files. This public endpoint returns an object with an items array. The server numbers pages from 1 and supplies a boolean more field.

```ruby
source :catalog, adapter: :rest, auth: :none

model Article, storage: :replica, source: :catalog, partition: :device do
  attribute :title, :string
  scope :topics do
    parameter :tags, [:string]
    request :get, "/articles/"
    query_params "tag[]": { from: :tags, repeated: true }
    response 200, path: "items", shape: :list
    paginate kind: :page, parameter: "page", start: 1, size: 20, more: "more"
    freshness expires_in: 5.minutes
  end
end
```

Two tags produce two query entries in order. The page number belongs to the open list. Changing the tags selects a different list. A refresh commits changes in membership, order, metadata and freshness together. A failed refresh leaves the last complete result readable.

For a timeline, use a keyset when the server accepts exclusive ID bounds. With descending IDs 12, 10 and 7, the older request uses 7. The newer request starts above 12. Send only one bound per request. A true continuation flag without a new anchor is an error. Store unread counts as metadata.

## Use GraphQL alongside REST

```ruby
source :library, adapter: :graphql, auth: :bearer

model Shelf, storage: :replica, source: :library, partition: :account do
  attribute :name, :string
  scope :owned do
    query "OwnedShelves"
  end
end
```

Supply the schema and selected document for this source. The query must select the identity and required fields. Public reads can use anonymous HTTPS. Protected messages require explicit configuration. A failed protected exchange never switches to plain requests.

**Delegated profiles are unavailable in this development build.** The public API has no way to verify, select or withdraw a subject under an active account.
Do not use `partition: :subject` to isolate profiles. Declaring a partition does not establish permission.

In two Rust host checks, an account signed in without selecting a profile. A direct subject lookup returned a successful miss.
A local subject create returned a receipt with an optimistic row. Neither call returned the required `NoSession`.
The create check did not verify whether the row persisted.

The 7.0 design retires previous observations on each subject change. A late reply cannot update the new subject even when both records use the same ID.

## Choose write semantics before the HTTP method

An endpoint that changes a subscription is a write even if it uses GET. Declare the effect explicitly. A direct write with replay disabled returns `Unconfirmed` if the connection breaks after possible execution. Check the server before submitting again.

For a recoverable command, specify a stable key the server recognizes or a way to look up the outcome. A lookup alone cannot authorize another submission. A 202 response means accepted for processing. A declared 204 success needs no fabricated object.

## Extend a protocol

Use REST for path parameters, repeated query names, forms, JSON, file parts and status mapping. Use a versioned Rust codec for a different message format. The codec converts typed values to an exchange and decodes the answer. Rust retains control of scheduling, credentials, cancellation and storage.

Choose realtime delivery independently. A custom WebSocket can deliver events without Action Cable. An event without enough evidence to update a row marks the affected scope stale. Refresh it when a reader is eligible. Neither Swift nor Kotlin needs a second cache or retry loop.

## Avoid mixing people or losing page entries

Bearer and protected sources require an explicit account or subject partition. A device partition is invalid for them. Local history shared by everyone on the device needs no account. Select a subject partition for local data belonging to one delegated profile.

Changing profiles closes access to the previous profile. Returning with fresh authorization can show its saved list offline. Changing the environment, origin or audience selects separate stored data even for identical account IDs. Replies from a previous visit cannot edit that list.

Use an occurrence key when the same article can appear twice. The two placements share one article. For a descending timeline, a newer page containing 13 and 14 puts 14 and 13 before 12. If invalid entries are skipped, valid wire IDs still move the anchor. An unreadable key anywhere in the page stops it before the cursor moves.

A shifting offset can skip a live row. Without a stable snapshot, reaching the end cannot remove unseen rows. For expiring cursors, declare the expiry error. DBLayer replaces the cursor with one first-page request and reports repeated expiry.

## Limit read bursts after reconnect

For a single-record scope, declare a matching multi-ID query only when it returns results in request order and identifies individual errors. GraphQL checks the pinned schema. REST checks typed declarations. Custom codecs supply a versioned description. The following directive belongs inside the scope. Use 100 only for a server that accepts 100 IDs.

```ruby
batch operation: "ArticlesById", max: 100
```

With 101 compatible IDs waiting together and enough room per request, Rust sends groups of 100 and 1. A second reader of the same ID shares its result. Releasing one reader leaves the others active. A failure at one position cannot erase another record.

Without a bulk query, Rust limits simultaneous requests. A reconnect and a socket gap do not create separate refresh queues. Local reads remain available while remote reads wait.

## When a parent page refreshes some cards

A screen keeps 70 distinct cards and observes their fields with Stale. All 70 expire offline. On reconnect the parent returns 20 complete cards and a next cursor. The first page covers those 20. The remaining 50 keep their previous timestamps. If the declared bulk query accepts 100 IDs, one request can refresh the remaining 50.

Returning only the same IDs refreshes no card fields. A local observation can use the parent's updates, but it never requests the missing fields. Choose [collection demand](design-7.md) when cards beyond the first page must also stay current.

## Reopening a replica at a different address

**Development limitation.** The current 7.0 branch returned a row from port 443 after reopening the same file on port 8443. This happened before the first request to port 8443. Keep each server's data in a separate file until [origin isolation passes](../PLAN-7.md). Preserve existing files during upgrades.

In the 7.0 design, the scheme, host and effective port identify the origin. For the same public source and dataset, `https://a.test/graphql` and `https://A.test:443/query` share stored rows. The route still matters when sending a request. Use a distinct source namespace or environment for different datasets on one origin.

Port 8443 selects a different origin. Returning to port 443 restores access to its rows. Sharing an HTTP client does not combine replicas. A direct read is transient.

## Visible rows after a gap

For 24 retained parents with only rows 21 through 23 on screen, bind remote demand to those three parents. Keep the other rows local. A confirmed event gap can invalidate fresh data. Network return also reloads fresh rows when the selection opts in. Retaining the first page grants no right to preload every related list.

Select the parent fields, ordered member IDs and card fields together. With a matching bulk operation and enough request capacity, one exchange refreshes the three parents. Display the membership from that same selection. Removing an ID from a list removes the association. It does not delete the card.

Check the second page before another event arrives. The title, member order and card values must all reflect the response. Missing evidence keeps the last usable snapshot visible. A later deletion event still applies independently.

## Partial results in 7.0

For a public GraphQL selection, both direct and stored reads work without signing in. Use a stored selection if a later local read needs the result. A failed account request never switches to public access.

An account reset leaves a public device read in progress. Keep waiting for its original answer. A stored selection also saves that answer for local reads. Resetting the device source itself ends its outstanding reads.

Suppose you request A, B and C. GraphQL returns valid updates for A and C, with null and only `NOT_FOUND` at `["nodes", 1]`. The index starts at zero. With the default policy, B keeps its cached value and reports a failure. A and C keep their positions and commit before the call completes.

An indexed `UNAUTHENTICATED` error rejects the entire exchange. None of those three updates commits. A member error such as `FORBIDDEN` affects only that position, even when the server also sent a value.

A hidden record can produce `NOT_FOUND`. Delete nothing based on that code alone. The selection must establish authoritative absence. An error inside a nested field does not establish that the parent disappeared. If the server returns the wrong number of positions, DBLayer rejects the vector before changing any row.

Node selections default to `absence: :retain`. Use `absence: :authoritative` only when the source guarantees that the missing item was deleted. A server that hides restricted items behind the same error cannot supply this guarantee.

For 101 IDs split into groups of 100 and 1, a lost second response leaves the first 100 results intact. After retries end, the last position reports the exchange failure. Repeated IDs retain their original positions.

## Save a local row by a compound key

The 7.0 compiler records the ordered fields in `unique_key` and omits it for unkeyed models.
This compiler checkpoint does not enforce uniqueness in SQLite. Keep keyed declarations out of deployed schemas until storage and upgrade checks pass.

In the 7.0 design, declare both identifiers in one unique key. A collection and an item together identify a progress row. Two collections can contain the same item. An ordinary index speeds up a search but does not make a pair unique.

Use required, stored scalar fields on a local model. Each field appears once. Keep the row ID outside the key. A malformed declaration returns `Invalid` before opening the file.

Before adding or replacing a key, check every complete tuple within its partition. For example, (A, 1), (A, 2) and (B, 1) can coexist. A second (A, 1) requires a conversion that preserves both row identities. An unresolved collision returns `Config(InvalidFormat)`. Reopen with the previous declaration after refusal. After success use the accepted key on every open.

For a new entry, supply the title and progress as insert values. Supply progress alone in the update patch. A later save retains the original title. To edit only existing entries, use update by key. A missing entry stays absent. If you require a specific revision, a missing or changed entry returns a conflict.

Use the returned row and revision for that edit. An ordered history subscription shows the latest committed order and can skip intermediate orders. When upgrading, map conflicting keys explicitly before activating the new database.

Use the version of the row you edited. Changes to other rows do not invalidate it. A deleted and recreated entry has a new identity. Expect a conflict if you submit its previous version. Text keys compare exact UTF-8 bytes. Keep their spelling consistent across devices.

Progress can move backwards. Save a new ordering value explicitly when a replay belongs at the top of the list. In a batch, a missing update target is skipped. A version conflict cancels the entire batch. For a remote record, edit only its local annotations through the stored identity.
