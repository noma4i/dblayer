# DBlayer

**7.0 has not passed candidate acceptance.** See the [checkpoint and remaining checks](PLAN-7.md#acceptance-checkpoint) before using this branch. Keep installed databases on the released version.

The generator validates [unused source declarations](docs/data-sources.md). Binding a model to a named source remains unsupported.

At open, the development reader requires a JSON object for each compiled model and checks explicit [local partition values](docs/data-sources.md). Without session ports it withholds the saved identity and refuses direct reads and creates on account and subject models. Read checks include [local attachment metadata and URLs](docs/recovery-7.md#restoring-a-signed-database). Keep scoped models out of deployed schemas until account isolation and upgrade checks pass.

For numbered GraphQL writes, [document fallback](docs/recovery-7.md#document-fallback) keeps the original request identity.
If the HTTP executor stops after a queued create reaches the server, [recovery](docs/recovery-7.md#missing-local-data-after-a-transport-task-panics) keeps the create linked to its saved request.

Cable uses a fresh [subscription ID](docs/cable-protocol.md#subscription-lifetime-in-dblayer-7) when readers return on the same socket.
An accepted WebSocket 4429 pause survives reader replacement, including when the server closes before the first challenge.
Data received before confirmation can still reach the next reader after cancellation. See the open checks in the plan.

Read the [7.0 design](docs/design-7.md), [reactive selections](docs/reactivity-7.md), [data sources](docs/data-sources.md) and [recovery guide](docs/recovery-7.md). The usage guide below describes 6.x.

ActiveRecord for Swift and Kotlin. Describe models once, store normalized data in SQLite, synchronize through GraphQL and receive live updates.

One Rust core serves iOS and Android. Swift and Kotlin only get thin bindings and a typed, Rails-like API generated from your model files.

Paginated scopes can use stored sequences to decide whether opening a stream needs a first-page request.

Interrupted write commands carry a typed discard reason when their target is removed while they wait, and the receipt of an open upload carries one when `cancelUpload` cancels the upload. See [errors](docs/errors.md).

Generated APIs escape language keywords while preserving JSON keys. SQLite also accepts keyword fields in storage, indexes and queries.

## Requirements

iOS 17, tvOS 26, macOS 14, or Android 6 (API 23) or newer. Android uploads need Android 13 (API 33). tvOS runs on arm64 devices and arm64 simulators.

On tvOS, pass a writable path in `Caches`. An intact file keeps committed local rows, and a missing file opens as a new store. The system can evict the cache, and pending local writes are then lost.

On Apple platforms DBlayer links its own SQLite under private names. An app can also link system SQLite without extra build flags.

The Apple binary exposes Swift only. `import DBlayer` gives an app no C module. Apps call the typed models. Test targets use `DBlayerTesting`.

## Highlights

- **Always live.** Every read of a model is a stream: a snapshot, then keyed deltas. Unchanged state produces no extra frame. There is no separate "observe" call to remember. A replacement snapshot that cannot be decoded ends the stream once with an `Internal` cause.
- **Refresh on entry.** A stream loads a stale relation on connect while keeping cached rows visible. `beginLoad()` gives the result of that load without starting another one.
- **Local first.** Data lives in SQLite. Reads never wait for the network, and writes are applied locally at once.
- Repeat `local` in a create operation to fill attributes from different singleton models.
- Filter subscription applications with value lists or `not`. Model declarations share one incoming stream.
- Use `membership list: { contains: :lists }` and `insert_on: :server` for event-driven node membership.
- Bind an event ID to a scope parameter to refresh its matching windows. Use `leaves_scope` to remove a receiver from one parameterless remote scope.
- **Partial child updates.** Parent fields copied through `sets` keep their values when the child omits those fields. Explicit null clears them.
- **Sync state on every record.** Each record knows if the server has seen it: `synced`, `pending`, `sending`, `failed` or `unconfirmed`. Build spinners, retry buttons and unsent banners on it, and query by it. An `unconfirmed` write, also the final write of an upload, is repeated only on [user consent](docs/sync-state.md#repeating-an-unconfirmed-write). `sendAgain` returns a `RepeatReceipt` at queue commit, and its `confirmed()` reports the final outcome. An explicit repeat keeps its authorization after a restart, even past the original queue deadline.
- **Offline writes.** Create, update and destroy are applied optimistically and queued. The queue survives restarts, is sent in order, rolled back on a final failure and replaces temporary ids with server ids. An update or action whose request is already admitted for sending keeps its server result when the server [deletes its row](docs/writing-data.md#rolling-back). OperationInfo.key identifies a queued write across restarts.
- **GraphQL without glue code.** Register your operations and point models at them. Responses of queries, mutations and subscription events are normalized into rows by one set of rules. Refetching after mutations, reconnects and app resume is automatic. Queries declared for foreground refresh also refresh after a cold start.
- **Typed GraphQL inputs.** Generated Swift and Kotlin types support recursive inputs and one-of choices, preserving omitted fields and explicit nulls.
- **No flicker.** One change is one commit. Observers see cascades, replacements and id swaps as a single transition, in order. Pull-to-refresh replaces data in one commit with no empty state in between.
- **Encrypted sessions.** The core builds and opens encrypted requests, numbers mutations and stores a pending mutation before it is sent, so a lost answer is repeated unchanged after a restart. The pending request reaches the disk before it is sent, so a power cut does not reuse its sequence number. After a lost answer, a later refusal does not free the sequence number: later writes wait until the server confirms the request. A failure of the HTTP executor also keeps a numbered request saved. A retry from an ended session epoch is refused with `NoSession` and does not resend the saved request. After a restart, the saved request of an upload batch with unreadable group rules is sent unchanged and later writes follow it. Session recovery delivers the answer to its queued mutation or upload step in Swift and Kotlin. A later standalone query waits for a pending direct mutation when both [upsert a common model](docs/server-sync.md#operations-without-a-model). Apps can [observe credential refusals](docs/server-sync.md#observing-session-refusals). A sequence conflict reports the held sequence and keeps the pending request while allowing server-confirmed logout. The same rules apply to queued work. A lost key stops a queued sign-in. A rate limit pauses one scope: a session for its calls, a first sign-in for the next sign-in, and never the confirmation of a registration whose challenge was refused. A `sessionCall` cancelled while the pause delays its first request is never sent. The app supplies only the HTTP post and the credential storage. See [server sync](docs/server-sync.md).
- **Write receipts for mutations.** When the server config announces them, each eligible direct, queued or upload step GraphQL mutation carries an id the server can recognize, and one the server never ran is sent again under a new number. A direct or queued write that the server settles without a result fails with a typed error. A queued write or upload that the server cannot confirm stays `unconfirmed` and is not sent again. A nonoptimistic `upsert` can declare [independent confirmation](docs/models.md#independent-confirmation-of-an-upsert) by a matching server row. See [write receipts](docs/server-sync.md#write-receipts) and [testing write receipts](docs/testing.md#testing-write-receipts).
- **Encrypted cable primitives.** Rust `CableLink` authenticates the server pin, creates the encrypted hello and encrypts subscription frames with directional keys. See [cable protocol](docs/cable-protocol.md).
- **Files built in.** A `file` field stores binary data. You never choose where bytes live: SQLite or disk.
- **Owned upload sources.** Upload admission copies files before committing. Files above 256 KiB live beside the database and survive removal of the original. The current singleton row shows and can cancel its [upload](docs/files.md#upload-to-a-row-that-does-not-exist), and the model type cancels it by id and action. Cancel withdraws a single upload before its final request reaches transport, including during a rate limit. A direct upload can replace an earlier attempt of the same action. Cancel or discard releases the request of a [running file step](docs/server-sync.md#upload-failures). A batch member keeps its [new position](docs/files.md) when another member leaves while its file is copied.
- **Full row ids in uploads.** An upload addresses its row by the full id, including colons, in every call and after a restart. See [uploads of a record](docs/files.md#uploads-of-a-record).
- **Typed upload rows.** Models with upload actions generate `uploadValues` with optional typed fields. The generator refuses an upload parameter named `source`, `prepare`, `maxBytes`, `account` or `id` where the generated call uses it. See [typed row values](docs/files.md#typed-row-values).
- **Android upload notifications.** The scheduled upload carries its initial notification. A user-initiated transfer keeps the network assigned to its job while Android restricts ordinary access for the app. See [Android background transfer](docs/files.md#android-background-transfer).
- **Cancelled pending uploads.** While cancellation removes a pending upload, new `supplySource` and `failSource` calls return `NotFound`.
- **Media preparation.** MediaLayer owns codecs and settings. DBlayer keeps its descriptor, handles restart and cancellation, and uploads the result.
- **Background file reads.** Upload reads and checksums run off asynchronous executor threads. Cancellation does not wait for queued file work.
- **Uploads in power saving.** Low Power Mode and Battery saver do not hold an upload. Only a lost network pauses it.
- **Reopening.** Wait for close to finish. During shutdown, the same opener refuses a new open with `Closed`. See [database lifetime](docs/design-7.md).
- **Background delivery.** Streams receive values from library threads. Disk reads use a bounded WAL connection pool beside the writer. Closing the database ends every stream and request. Close also waits until the database answers the local writes in progress. An awaited close releases the SQLite file handles of the writer and the readers without a second open. Never remove the WAL or SHM file separately. See [threading](docs/threading.md).
- **Released readers finish.** A new iterator or collector on a released stream gets `closed` once and ends. A reader of a retired entity source gets one terminal value, and a refused `pull` does not consume it. See [claiming a reader](docs/value-bridge.md#claiming-a-reader).
- **One core, two platforms.** All logic is Rust. Swift and Kotlin contain no business logic.
- **Versioned cached rows.** Each row sent to Swift or Kotlin includes its stored revision, so readers can reject older values. A server row that omits a declared `server_revision` is not saved.
- **Immediate cached entities.** The first reader gets a row already in memory without waiting for a subscription delivery or reading disk. Native callbacks never keep entity sources alive. Deliveries from a replaced database cannot overwrite current entities.

## Documentation

- [Getting started](docs/getting-started.md)
- [Describing models](docs/models.md)
- [Local and synced models](docs/storage-models.md)
- [Nested value types](docs/nested-types.md)
- [Parent fields copied from children](docs/parent-fields.md)
- [Live data and queries](docs/live-data.md)
- [Value bridge](docs/value-bridge.md)
- [Writing data](docs/writing-data.md)
- [Sync state of a record](docs/sync-state.md)
- [Server sync](docs/server-sync.md)
- [Cloud sync](docs/cloud-sync.md)
- [iCloud Drive documents](docs/icloud-documents.md)
- [Drive notifications](docs/drive-notifications.md)
- [Cable protocol and custom transports](docs/cable-protocol.md)
- [Files](docs/files.md)
- [Threading and performance](docs/threading.md)
- [Testing](docs/testing.md)
- [Errors](docs/errors.md)
- [Architecture](docs/architecture.md)
- [App migration](docs/app-migration.md)
- [Public API index](docs/api-index.md)
- [Android R8 checks](docs/android-r8.md)
- [Releasing](docs/releasing.md)

Core tests check shared behavior. Swift and Kotlin tests check bindings and platform APIs. The full check also rejects missing network coverage reports.

## How a model looks

Models are described in `.dbl` files with a Rails-like syntax:

```ruby
model User do
  attribute :name, :string, null: true
  attribute :avatar, :file, null: true
end

model Moment do
  attribute :uuid, :string
  attribute :userId, :id, null: true
  attribute :text, :string, null: true
  attribute :media, :json, default: {}
  attribute :createdAt, :date
  index :uuid
  index :userId, :createdAt
  belongs_to :author, class_name: User, foreign_key: :userId, touch: true
  has_many :vibes, dependent: :destroy
  scope :recent do
    order createdAt: :desc
  end
  scope :feed do
    query "MomentsFeed"
    freshness expires_in: 5.minutes
    subscribe "MomentEvents", apply: { effect: :upsert, delete_if: "destroyed" }
  end
  operation :create do
    mutation "CreateMoment"
  end
  operation :destroy do
    mutation "DeleteMoment"
  end
end
```

The generator turns these files into typed Swift and Kotlin models and a model specification for the core. Nested `attribute` blocks generate their value types too, with reusable names, optional attributes, defaults and JSON key aliases. Keep attribute declarations in `.dbl` and add app behavior in extensions. See [describing models](docs/models.md#nested-objects-and-lists).

A scope declared with `node: :one` reads one entity with GraphQL `node(id:)`, and `Group.node(id)` returns the typed row or nil. See [node reads](docs/models.md#node-reads).

A model mutation can hide a related row immediately when an enum argument matches. See [optimistic operation effects](docs/models.md#effects-of-an-operation-before-the-answer).

Media queries distinguish an absent parent from an invalid marker response. See [media library loading](docs/live-data.md#media-library-with-marker-and-tail).

Paginated scopes append new rows and update repeated rows at their existing positions. See [loading more rows](docs/live-data.md#loading-more-rows).

Use `dblayer-gen explain models/*.dbl` to inspect generated tables, indexes and SQLite query plans before building the app.

## What using it looks like

See [release dependency examples](docs/getting-started.md#use-a-release) for Swift and Kotlin.

The generated bindings give you a live property. Declare the query, use the rows, the screen updates itself. Writes are one line and need no reload code.

### Swift

```swift
struct FeedView: View {
  let moments: Projected<Moment>

  init(scope: AccountScope, userId: String) throws {
    moments = Projected(try scope.stream(Moment.where(Moment.userId == userId).order(Moment.createdAt.desc).limit(20)))
  }

  var body: some View {
    List(moments.rows) { MomentRow(moment: $0) }
      .refreshable { try? await moments.refresh() }
  }
}

let moment = try await Moment.create(text: "hello", in: scope).optimisticValue   // shown at once, queued, synced
try await user.attach(.avatar, source: fileURL, name: "a.png", mime: "image/png")   // typed file call
```

### Kotlin

```kotlin
class FeedModel(me: User, scope: AccountScope) : ViewModel() {
  private val query = Moment.where(Moment.userId eq me.id).order(Moment.createdAt.desc).limit(20)
  val moments = Projected(scope.stream(query), Moment, viewModelScope)   // rows: moments.projection
}

val moment = Moment.create(text = "hello", account = scope).optimisticValue   // shown at once, queued, synced
user.attach(User.avatar, source = file, name = "a.png", mime = "image/png")   // typed file call
```

When two screens show the same row, use [`scope.projectedEntity`](docs/live-data.md#sharing-a-live-row).
The second screen can read the latest delivered value immediately. Each screen can stop reading independently.
Use `scope.peekProjectedEntities` to show active rows in a list before its first delivery.

### Encrypted sign-in

Fetch config before opening the database. Both platforms use the same Rust code without credentials or local storage.

```swift
let config = try await DB.serverConfig(encrypted: encrypted, platform: .ios, version: appVersion)
if config.updateRequired { showUpdate(config.storeUrl) }
```

```kotlin
val config = DBlayer.serverConfig(context, encrypted, AppPlatform.ANDROID, appVersion)
if (config.updateRequired) showUpdate(config.storeUrl)
```

```swift
try await DB.open(
  encrypted: EncryptedConfig(origin: "https://api.example.com", serverKey: serverKey, pin: serverPin, endpoints: endpoints, protocolLabel: protocolLabel, cablePurpose: cablePurpose, cableChannel: cableChannel),
  credentials: AppCredentials(), modelsJSON: modelsJSON, path: path, uploadTaskTitle: "Uploading"
)
try await DB.sessionCall("otp", body: PhoneBody(phone: "+61400000000"))   // class: .authenticationChallenge
```

```kotlin
DBlayer.open(
  context,
  encrypted = EncryptedConfig("https://api.example.com", serverKey, serverPin, endpoints, protocolLabel, cablePurpose, cableChannel),
  credentials = AppCredentials(context), modelsJson = modelsJSON, path = path,
  uploadNotification = UploadNotification("Uploading", "Your files are on their way", R.drawable.ic_upload),
)
DBlayer.sessionCall<PhoneBody, JsonElement>("otp", PhoneBody("+61400000000"))   // class AUTHENTICATION_CHALLENGE
```

Cancelling a `sessionCall` before its first request withdraws it; after that request the call goes on. When the cancelled call was an authentication challenge or confirmation, `interruptedSessionAnswer` returns its answer once, as after a killed process. After several interrupted calls it returns the answer of the latest one.

Declare the code step as `.authenticationConfirmation` (`AUTHENTICATION_CONFIRMATION` in Kotlin). `sessionStatus().phase` is `.pendingAuthentication` (`PENDING_AUTHENTICATION`) after the challenge and `.active` after the confirmation. See [server sync](docs/server-sync.md#encrypted-session).

Await `DB.open` in Swift or call suspend `DBlayer.open` from a Kotlin coroutine.
The optional `cloud` argument defaults to `nil` in Swift and `null` in Kotlin.
Cloud sync is off by default. Pass a CloudKit or Drive configuration to make it available.

```swift
try await DB.open(modelsJSON: modelsJSON, uploadTaskTitle: "Uploading", cloud: cloud)
```

```kotlin
DBlayer.open(context, modelsJson = modelsJson, uploadNotification = notification, cloud = cloud)
```

Set `initiallyEnabled` to false when users opt in from app settings. The database saves later changes.
See the [cloud sync guide](docs/cloud-sync.md) for the toggle, sync state, and record status.
A cloud send result that fails to apply does not discard the other send results. Fetched records are not covered by this.

Opening files, WAL and format checks runs on the library's worker pool.
Open the database once at app start. A second `open` while it is open throws, whatever its parameters. Failed opens allow retry.
`AppCredentials` is app code that implements `CredentialStore` over the Keychain or the Keystore, see [server sync](docs/server-sync.md).
If `get` finds no credential for a stored session, `open` clears local account data and returns signed out. A read error preserves the account.

Omit `encrypted` and `credentials` for ordinary GraphQL through `endpoint` or a custom `transport`.
Omit the endpoint and transport too for a local database. See [server sync](docs/server-sync.md) for arguments and errors.

See [docs/live-data.md](docs/live-data.md) for UIKit, view models, single records, loading state and diffs.

### Decode issues

A list declared with [`on_invalid: :drop`](docs/models.md#nested-objects-and-lists) leaves out an element it cannot read. Pass the optional `decodeIssues` at open to hear of it:

```swift
final class DecodeReports: DecodeIssueSink {
  func report(model: String, list: String, index: UInt64, field: String, source: String) {
    print(model, list, index, field, source)
  }
}

try await DB.open(modelsJSON: modelsJSON, uploadTaskTitle: "Uploading", decodeIssues: DecodeReports())
```

```kotlin
class DecodeReports : DecodeIssueSink {
    override fun report(model: String, list: String, index: ULong, field: String, source: String) {
        println("$model $list $index $field $source")
    }
}

DBlayer.open(context, modelsJson = modelsJson, uploadNotification = notification, decodeIssues = DecodeReports())
```

`list` is the path of schema names to the list, such as `box.cards`. `field` names the unreadable member of the element. `index` is the zero-based position in the list as the server sent it. `source` is `server`. A report holds no values and no row ids. What the app does with a report is its own choice.

## Repository layout

| Path        | Contents                                             |
| ----------- | ---------------------------------------------------- |
| `core/`     | The Rust core: storage, writes, queries, sync, files |
| `gen/`      | `dblayer-gen`: `.dbl` parser and code generator      |
| `fixtures/` | Example models used by tests                         |
| `swift/`    | Swift package with the bindings                      |
| `kotlin/`   | Android library module with the bindings             |
| `docs/`     | Developer documentation                              |
| `scripts/`  | Build and check scripts                              |

## Build and test

Requirements: Xcode, Android SDK with NDK, Homebrew `rustup` with the iOS and Android targets, JDK 17 and Gradle 9.

```sh
export PATH=/opt/homebrew/opt/rustup/bin:$PATH
bash scripts/check_dblayer.sh      # cheap checks, then the Rust, Swift, Kotlin and device lanes at the same time (--fast: touched directories only)
cargo test                         # Rust core and generator only
```

The Rust toolchain is pinned in `rust-toolchain.toml` (channel and cross targets).

More in [docs/getting-started.md](docs/getting-started.md).
