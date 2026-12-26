# Cable protocol

The close rules below describe the 7.0 design. See the [acceptance checklist](../PLAN-7.md) for current implementation gaps.

`transport::CableLink` implements the cryptographic exchange for `EncryptedConfig.endpoints.cable`. It has no socket, timer, database or credential storage access.

| Call                                             | Result                                                  |
| ------------------------------------------------ | ------------------------------------------------------- |
| `CableLink::open(config, challenge, credential)` | Connection state and RSA-OAEP/A256GCM hello             |
| `seal(body)`                                     | Client frame with the next sequence number              |
| `receive(token)`                                 | Authenticated server message with validated fields      |
| `close()`                                        | Erases both directional keys and refuses further frames |

Use the HTTP `EncryptedConfig` for cable. The bundled SPKI must match its SHA-256 pin, and the challenge must name that same pin.
The hello binds the audience, path, challenge, credential, client X25519 public key and random response key.
HKDF-SHA256 derives separate client and server keys from the X25519 secret and response key.
The first server frame must be `ready` with the challenge digest. Repeated ready messages, reordered frames and unknown fields are refused.

Frames use compact JWE with the exact protected header `{"alg":"dir","enc":"A256GCM"}`.
Client frames are limited to 32 KiB. Server frames are limited to 256 KiB. Each direction permits 2^20 frames per connection.
An incoming failure retires both keys. An authenticated `closing` message returns its code and reason, then retires both keys.
`CableError` distinguishes untrusted pins, invalid challenges, invalid frames, sequence failures, size limits, exhausted keys and closed connections.

X25519 private material, derived keys and temporary hello plaintext use zeroing storage. Dropping a connection also erases its stored keys.
The public vectors in `fixtures/change-events/kat.json` contain test keys only. Tests compare hello plaintext and all four encrypted frames without printing key material.

Swift and Kotlin use the same `EncryptedConfig(origin, serverKey, pin, endpoints, protocolLabel, cablePurpose, cableChannel)` for config and `open` calls.
Fetch config with `DB.serverConfig` or `DBlayer.serverConfig` before opening the database.
Config posts to `EncryptedConfig.endpoints.bootstrap` without credentials, sequence or Cable connection. See [server sync](server-sync.md).
The platform opens the WebSocket with `openCable` and reports every frame to the `CableEvents` the core passes in. Rust handles encryption, subscriptions, reopening and timers.

The core opens the WebSocket only while a session is committed, the network is up and a reader wants a channel.
When a model declares `cable_when`, the stored value of its field must also be true. A false value closes the socket. A true value permits opening after any remaining server pause.

## Platform sockets

`DB.open` and `DBlayer.open` choose a platform transport when `transport` is omitted.
Swift uses `URLSessionWebSocketTask`. Kotlin uses OkHttp WebSocket.
The core builds the address: it combines `EncryptedConfig.endpoints.cable` with `EncryptedConfig.origin`, HTTPS becomes WSS and development HTTP becomes WS. The platform opens that address as given.
Every open creates one `PlatformSocket` object that the core holds. The core sends text with `send` and ends the socket with `close`. The platform reports in order what happens on that socket and keeps no registry of sockets.

### Transport trace

`UrlSessionTransport(trace: true)` writes one `os_log` line per HTTP request, file PUT and cable event to the category `dblayer.transport` of the subsystem `com.noma4i.dblayer`; with `trace: false` (the default) it writes nothing.
It is for development. A line carries only metadata, such as the operation name, the session sequence, the timings of the connection and the outcome. It never carries a body, a header, a credential or a query string.

## Your own transport

`DB.open` and `DBlayer.open` take any `Transport` in `transport`. The interface has five calls:

| Call                                         | What the core expects                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| -------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `appHeaders()`                               | The headers of the app. The core reads them again for every request and cable, merges them with its own headers and the `User-Agent`, and passes the result in `HttpRequest.headers`                                                                                                                                                                                                                                                                                                                                                    |
| `send(request)`                              | One HTTP exchange of `HttpRequest` (`author`, `requestId`, `attempt`, `url`, `method`, `headers`, `body`, `connectMs`, `requestMs`, `purpose`, `responseLimit`). `responseLimit` is the most bytes of the answer to read: count while reading and fail with `RawFailure` domain `DBlayer.ResponseLimit` and code 1 at the next byte. Set the headers as given. Return `RawOutcome.response(status, etag, body)` for any HTTP answer, or `RawOutcome.failed(RawFailure)` when no answer came. Do not follow redirects, retry or classify |
| `openCable(url, headers, connectMs, events)` | Open the text socket at `url` with `headers` as given, report to `events` and return `CableOutcome.open(connection)` after the handshake, or `CableOutcome.failed(failure, handshakeStatus)`. When the core cancels the call, cancel the socket and end the call                                                                                                                                                                                                                                                                        |
| `put(target, file, identity, progress)`      | `target` is `PutTarget(url, headers, connectMs, requestMs, responseLimit)`. Send the `length` bytes of the file from `offset` with PUT, set the headers as given and return `RawOutcome.response` with the status and the `ETag`. Call `progress.sent(bytes)` while it sends. The core cancels the call when it gives up (Swift task cancellation, Kotlin coroutine cancellation): end the HTTP request then, there is no flag to poll. `requestMs` is the idle bound of the upload, a file has no total bound                          |
| `rotateConnections()`                        | Make the next request and the next cable open use a new connection (`URLSession.flush`, `connectionPool.evictAll()`). Requests in flight finish on their own. The core calls it after a timeout, a lost connection or an unreachable host, and when the phone changes its path or comes back online                                                                                                                                                                                                                                     |

The GraphQL address of a database without an encrypted session is `endpoint` of the open call. The core validates the addresses it builds before it hands them to a transport.

`RawFailure` has the raw facts of the failure: `domain` (the `NSError` domain, or the class name of the exception), an optional `code` and the `message`. The core derives the class from a table of known domains, codes and exception classes. An error the table does not know is a failed connection. An interrupted secure connection, `NSURLErrorDomain` -1200 or a `javax.net.ssl.SSLHandshakeException` without a certificate cause, is such a failure. For an `SSLHandshakeException` with a certificate cause, the Kotlin client reports `java.security.cert.CertificateException` or `java.security.cert.CertPathValidatorException` as `domain`.

| `domain` and `code`                                                                                                                                                                                                                                | Class                                                                                              |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| `NSURLErrorDomain` -999, `Swift.CancellationError`, `java.util.concurrent.CancellationException`, `kotlinx.coroutines.JobCancellationException`, `kotlinx.coroutines.TimeoutCancellationException`, `java.io.IOException` with the text `Canceled` | The call was cancelled                                                                             |
| `NSURLErrorDomain` -1201 to -1206, `javax.net.ssl.SSLPeerUnverifiedException`, `java.security.cert.CertificateException`, `java.security.cert.CertPathValidatorException`                                                                          | The server certificate is not trusted                                                              |
| `NSURLErrorDomain` -1003, -1004, -1006, -1009, -1018, -1020, `java.net.UnknownHostException`, `java.net.ConnectException`, `java.net.NoRouteToHostException`                                                                                       | The host is unreachable or the device is offline                                                   |
| `NSURLErrorDomain` -1001, `java.net.SocketTimeoutException`, `java.io.InterruptedIOException`                                                                                                                                                      | A timeout of the call expired                                                                      |
| `DBlayer.ResponseLimit` code 1                                                                                                                                                                                                                     | The answer passed `responseLimit`: a read fails with `ResponseTooLarge`, a mutation is interrupted |
| anything else, `url`                                                                                                                                                                                                                               | Any other failure of the connection                                                                |

The core sets the timeouts and bounds every HTTP exchange itself: `send` ends with a timeout 30 seconds (`requestMs`) after the core called it, the core cancels the call and drops a late answer. A PUT keeps the step timer of the transfer. The platform timeouts below are its own protection. On Apple platforms the applied bound is the idle timeout of the request (`URLRequest.timeoutInterval = requestMs`): there is no connect bound and no total bound. Kotlin applies all four: connect, read, write and call.

`CableOutcome.failed` carries `handshakeStatus`, the HTTP status of a refused upgrade when the server answered. The core turns a status other than 101 into an `Http` error.

`CableEvents` has `frame(text)`, `binary(bytes)` and `ended(closeCode, reason, failure)`. Call them from one serial context per socket, in the order they happen. Call `ended` once when the socket ends: `closeCode` and `reason` are the close frame of the peer when it sent one, `failure` is the raw error when the connection broke. A binary frame ends the cable: the core closes the connection with code 1003. The core keeps at most 256 unread frames per connection and ends a connection that outruns its reader with code 1013.

`PlatformSocket.send(text)` is asynchronous. Declare it as `async` in Swift and `suspend` in Kotlin. Return false when the socket refuses to accept the text. Otherwise, return once a later close will follow the text. With URLSession, await the native send completion. With OkHttp, return the result of enqueueing the text.

`PlatformSocket.close(code, reason)` sends a close frame with that code. The core calls `PlatformSocket.cancel()` when the 2-second drain expires. Both are safe to call again.

A transport that does not open a cable socket returns `CableOutcome.failed`, like `MockTransport`.

```swift
try await DB.open(encrypted: encrypted, credentials: credentials, modelsJSON: modelsJSON, uploadTaskTitle: "Uploading")
```

```kotlin
DBlayer.open(context, encrypted = encrypted, credentials = credentials, modelsJson = modelsJson, uploadNotification = notification)
```

## Cable closes

`DB.cableCloses()` in Swift and `DBlayer.cableCloses()` in Kotlin give a stream of `CableCloseItem` (`CableCloseStream` in Swift): `ready` when the stream starts, `close` with the `position` and the `CableClose` event (connection id, code, reason, failure, initiator and `intended`), `lost` with the `first` and `last` positions of closes that are gone, and `ended` with an `EndCause` when the stream ends by itself.

The stream belongs to the session. Session termination discards unread reports, including the close that triggered revocation.
The reader can receive `ended` directly, without a final `close` or `lost` item.

```swift
for await item in try DB.cableCloses() {
  switch item {
  case .ready: break
  case let .close(position, event): log(position, event.code, event.initiator)
  case let .lost(first, last): log(first, last)
  case let .ended(cause): log(cause)
  }
}
```

```kotlin
DBlayer.cableCloses().collect { item ->
    when (item) {
        CableCloseItem.Ready -> Unit
        is CableCloseItem.Close -> log(item.position, item.event.code, item.event.initiator)
        is CableCloseItem.Lost -> log(item.first, item.last)
        is CableCloseItem.Ended -> log(item.cause)
    }
}
```

## Subscriptions

Opening goes through the challenge, the channel confirmation, hello and an encrypted ready.
Each subscription gets its own string id. The `subscribed` confirmation marks the wire subscription ready inside the core. A `next` message yields a GraphQL response.
Cancel sends `unsubscribe` for the chosen id only. The last cancel closes the socket.

### Subscription lifetime in DBLayer 7

Share one active subscription for equal operations and variables within the same access scope.
Give each new attempt a fresh id on that socket, including a retry or an immediate return to the same screen.
An update already in transit for the retired id cannot change the new reader or its stored row.
The same rule applies to late confirmations, refusals and completions.

The peer must echo the exact ID from the subscribe frame. Identify the operation by its document and operation name.
An ID identifies one attempt only. The client checks it again after decoding, before accepting the update.

**Open issue in the development build.** A message received before confirmation can survive cancellation.
Confirmation of a new attempt can commit that earlier message. A later update can hide the extra write in the final row.

Local reader registration and server confirmation are separate. A local reader can be ready while its subscription awaits confirmation.
Hold early data in receive order. If confirmation takes 10 seconds, retire that attempt and report a gap.
With continuing demand, a completion or a retryable error also starts a retry after backoff.
A permanent refusal affects only its subscription key. A new eligible reader can request it again.

If a remote selection lost coverage, keep the repair request until a covering read restores it.
During recovery, only a read started after confirmation restores live coverage.
Without live demand, a later explicit read can restore cached freshness. A later live subscription still checks the uncovered interval.
An event reader alone grants no permission to fetch a row. A passive reader starts no repair.
Keep the declared gap policy for selections that retain their contents without a reread.

### Server codes and subscription refusals

Copied server enumerations can reject authenticated refusals and cause repeated connections instead of stopping the affected subscription.
The client validates code shapes without copying the server's vocabulary.

| Field               | Validation and meaning                                                                          |
| ------------------- | ----------------------------------------------------------------------------------------------- |
| `error.code`        | 1-64 ASCII uppercase letters, digits or underscores. Preserve the string in the GraphQL failure |
| `error.retryable`   | Boolean. This flag alone decides whether the refused subscription retries                       |
| `closing.reason`    | The same string shape as `error.code`. Unknown reasons remain valid                             |
| `closing.code`      | Integer from 1000 through 4999. Unknown codes remain valid                                      |
| `t` and field names | Closed message grammar. Unknown message types and fields remain invalid                         |

An `error` for a subscription contains its `id`, `code` and `retryable`, without a message or reason field.
With `retryable=false`, stop that subscription. Its dependent event streams end with `ended(invalid)`. Other keys for the same model stay active. Windows get no error. The subscription opens again only when a new reader asks for live data. The foreground event and the return of the network do not restart it.
With `retryable=true`, the readers of `scope.events(Model)` get `gap`, and the subscription retries after backoff.
Code spelling never selects retry behavior. For example, `REFUSED` can stop or retry according to the flag.
Removing the last subscription stops retries and keepalive. Only the 2-second close deadline remains while the socket drains.
Other active subscriptions keep using their connection when one subscription is refused.

An authenticated `closing` still closes the connection as requested by the peer.
The documented session-ending close values below keep their meaning. Other valid close values use normal reconnect backoff when subscriptions remain.
For an ordinary retryable drop, check whether this connection delivered admitted subscription data.
If it did, reconnect immediately. Otherwise wait for the reconnect delay, even on the first drop.
Server retry limits still apply.
The code-shape check is shared by error codes and closing reasons, so new server vocabulary needs no client enumeration update.

| Subscription     | Handling                                                                                        |
| ---------------- | ----------------------------------------------------------------------------------------------- |
| `recordEvents`   | Declared response paths select the reread or local removal from `changed_by`                    |
| `bulletinAdded`  | The event creates a row of the memory model Notice without an HTTP read                         |
| `presenceSignal` | `apply` copies declared fields when `matches` accepts the event, `reset_after` resets the value |
| `recordSignal`   | The event creates a row of the memory model InteractionNotice without an HTTP read              |

After an event is applied, the core publishes a model event with the rows before and after. `via: :observed` rereads each observed read of the model once.
`recordEvents` does not replace row fields. A matching `removes_on` kind removes the cached row without HTTP or a mutation.
Other kinds use the HTTP reread through the encrypted client and the normal SQLite column write.
Memory model notices get a UUID when the server sends no id. Their rows live in memory only and `expires_in` deletes them.
A local scope with `subscribe` opens the subscription at the first reader. It releases the subscription after the last reader leaves.
Events are lost while no reader exists. The server does not replay them.
Records of undeclared areas are ignored and are not counted. A record without area, id or kind increases `refusedEvents` of `subscriptionCensus()`.
After missed events from a broken subscription or lost channel, the library marks observed selections of affected models for rereading.
The mark survives an app restart. A load must start after the mark and satisfy the coverage rules above.
Time-based freshness does not clear the mark, even when the selection is fresh.
Node reads and remote relations default to `5.minutes`. A zero duration always expires. The first `Ready` starts no extra reread.
Expiration alone starts no request. Received events still trigger their normal immediate reread.
The REACTION area may point to several node reads. Then 1 HTTP request runs for each declared model.

While a live subscription exists, 25 seconds without an outgoing encrypted frame start a ping. Incoming frames do not delay it.
If no pong arrives within 10 seconds, the client closes the socket and reopens it. Other frames do not count as a pong.
A pong confirms the outstanding ping only when it echoes that ping's `ts`, so delayed pongs cannot confirm a later ping.
The pending socket receive survives timer, subscription and cancellation events until it returns a frame or the connection closes.
The client reads its credential before opening a socket. A handshake timeout closes the socket.
After the last socket drains, no subscription means no connection or timer. Failed opens and closes before any admitted subscription data increase the reconnect delay.
The first delay ranges from 800 to 1,000 ms. The ceiling doubles to 30 s. Jitter subtracts up to 20% from each ceiling.
Each session owns its jitter seed, allocated from an atomic session counter without reading a clock.
Only admitted subscription data resets the counter. Ready, `subscribed` alone and data awaiting confirmation leave it unchanged.
Unknown subscription ids and malformed or empty responses preserve the retry count and pending ping deadline.
Offline state and an empty subscription list use no attempts and add no retry delay.
Going offline clears the local retry delay. When the network returns, the failure count starts from zero.
An eligible reader can reconnect immediately unless a server pause remains.

A native WebSocket close with code 4429 can arrive before the first challenge or on an established socket.
Once DBLayer accepts the limit, it keeps the deadline for that session even when the last reader leaves.
For example, if the server requests 8 seconds and a reader returns after 1 second, 7 seconds remain.
The client waits for the later of the local retry deadline and the server deadline. A new session starts without the previous session's pause.
The last cancellation, offline transition or transport drop interrupts a pending socket open or handshake receive.
For an open socket the native close observer remains until completion or the drain deadline.
Renewed demand in the same session waits for this decision. Database shutdown cancels the socket without waiting for the peer.
The platform observer reports the connection state to the core, which passes it to the transport.

| Close                                                    | Result                                                                                         |
| -------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| HTTP 401 or 403, opening errors without verified revocation, unbound 4401 | Preserve the session and reopen with backoff when eligible. |
| Verified 4401 on a profile with revocation | End the bound session. No socket reopens for it. |
| 4403, ACCOUNT_LOCKED or LOGGED_OUT                       | Reopen with backoff, like a dropped connection                                                 |
| 4429                                                     | Reopen after the longer of the backoff and `retryAfter` seconds of a JSON close reason, 5 s without it |
| 1003, 1006, 4400, 4408, 4409, 4430, 4500, 4503           | Reopen immediately if this connection delivered admitted data. Otherwise apply backoff. |

Only verified 4401 ends the session. An authenticated closing message carries the peer code and reason.
For a native close, the secure origin must be verified and the client must have sent the credential hello for the pinned challenge.
The initial upgrade identifies no credential. A native 4401 before the challenge cannot revoke a session.
Report that close to the socket observer. Keep it out of the account refusal stream.
The first admitted terminal decides the outcome. A later native acknowledgement cannot replace it.
A subscription failure never reaches the `error` of a list or entity stream: windows keep their own load state. User-initiated configuration requests and queries remain available.
`DbError` keeps socket close codes and GraphQL extensions. Kotlin exposes the same data through `DbException`.

The fixtures `fixtures/change-events/subscriptions.json` hold the requests and responses of all 4 subscriptions.
`fixtures/change-events/changes.dbl` shows the choice of HTTP reads. A fake socket checks the full exchange, the HTTP JWE and the row write.
