# DBLayer 7.0 delivery checklist

Work on 7.0. Keep 6.0 frozen. Integrate with master only after acceptance and owner direction.
Use the [design guide](docs/design-7.md), [data sources](docs/data-sources.md), [reactivity](docs/reactivity-7.md) and [recovery](docs/recovery-7.md).

## How to count progress

A checked implementation item requires a reviewed change, the unchanged public test passing, and relevant regression evidence.
Record its commit and proof ID here. A RED identifies a missing behavior. A passing baseline identifies existing behavior.
Neither completes a subsystem. Split large items as proofs land. Reopen any item that loses its evidence.

- [x] Separate the frozen 6.0 branch and active 7.0 branch.
- [x] Define Rust ownership, native responsibilities, failure rules and acceptance criteria in the design set.
- [x] Register the first public scenarios V701-V723. V703 passed at baseline.
- [ ] Map remaining design obligations to unique public proofs, including currently unreachable calls and external probes.

For each item, document reachable states, ordering, fallback and recovery first. Assign different Herdr authors to tests and production.
Require an exact failing observation before implementation. Reject duplicate coverage, private controls, setup failures and placeholder assertions.
Run independent blind Astra and Opus reviews for each high-risk batch. Resolve findings before acceptance.
Keep test, implementation and documentation steps reviewable. Do not publish failing checkpoints.

## 1. Establish the baseline and execution model

- [ ] Inventory deployed versions, stored formats, consumer calls and repeated failures. Freeze upgrade inputs and the last published performance baseline.
- [ ] Rank local workloads on physical Android and Apple devices before tuning. Freeze the slowest three per platform.
- [ ] Enforce process ownership, ordered admission, bounded work, cancellation and closure with immediate resource release. Cover V701 and V711.
- [ ] Demonstrate resource retirement after caller cancellation. Overlap with an isolated observer alone cannot prove a leaked database.
- [ ] Prove shutdown under saturation, concurrent waits, late callbacks, dropped callers and repeated reopen. Fence every generation.
- [ ] Implement single-writer commits, consistent parallel reads, storage failures, local fields, derived values and durable versus temporary storage.
- [ ] Preserve compatible data and refuse unsafe migrations without touching originals. Include V702, V705 and V707.
- [x] Reject missing disk paths for durable local, mixed and replica configurations. Preserve memory-only use (V707, c3bc95f36).
- [x] Refuse SQLite URI paths for durable storage and reopen reserved-looking literal filenames (V707, 53f4a76f3).
- [ ] Preserve unreadable non-database bytes and attachments on open failure. V726 reopened after the one-byte input bypassed 553b6fda6.
- [ ] Establish ownership before changing SQLite or its neighbors. Cover unrelated databases (V728), orphan attachments (V729), journals (V734) and historical formats.
- [x] Reject SQLite file URIs for volatile models before Store creation (V707, RED d1f400162, GREEN dec689016).
- [ ] Preserve attachment identity across links, direct upgrades and interrupted restores. Prove truncated database recovery without modifying the original.
- [ ] Compare actual databases from 77 candidate dependency versions across 21 provisional DDL groups. Check union encoding, optional cloud tables and model fingerprints separately. Reconcile the list with distributed builds.

## 2. Establish independent data paths

- [ ] Generate typed Rust, Swift and Kotlin calls from one DSL. Reject ambiguous models and unsupported combinations before open.
- [ ] Generate partitioned compound keys, atomic insert and patch, update without insertion and conditional edits. Prove history ordering and direct upgrade on both clients.
- [x] Compile ordered local keys independently of ordinary indexes (local_identity, 9eff664f7 and dfdd3eb13).
- [x] Reject an explicitly empty key at open and preserve unkeyed rows (V731, a51e5cc33).
- [ ] Enforce the tuple in storage. Check input field validity, ordered schema comparison, duplicate detection during conversion and concurrent edits.
- [ ] Separate local-only use, GraphQL, REST, custom codecs, Cable and object transfers. Prove plain and protected configurations independently.
- [ ] Enforce origin and trust rules before sends. Protect credentials, bootstrap, account transitions and recovery of pending numbered exchanges.
- [x] Refuse cleartext standard GraphQL endpoints before dispatch, including loopback (V704, 86f5ee375).
- [ ] Check malformed origins, diagnostic redaction, protected endpoints and redirects through real clients.
- [ ] Make consent, replay, clock correction, sequence allocation and credential turnover safe across cancellation, concurrent sends and process death.
- [ ] Support anonymous reads, offline reopen and device access across account reset. Include V703, V704, V706, V708 and V714.
- [x] Reject swapped supplied IDs before writing any member. Preserve revisions and allow same-vector recovery (V718, b47be6288).
- [x] Reject short and oversized ordered vectors before writing any member. Exclude unrequested rows (V724, b47be6288).
- [ ] Extend V724 with an extra null and immediate recovery after each shape. Check passive freshness independently.
- [ ] Protect stored rows from unexplained nulls. Distinguish a missing selected ID from a valid alternate type using declared schema metadata.
- [ ] Replace row-only bulk results in Rust and generated APIs. Migrate V718 and V724 in place to shared Invalid per affected position.
- [x] Preserve a stored row at an unexplained null and commit its neighbors (V725, a52b653ad).
- [x] Keep the stored row and revision on a forced single read with bare null or undeclared NOT_FOUND (V727, c863563bf).
- [ ] Verify the caller result, membership and freshness after ambiguous single reads.
- [ ] Verify single lookups, positional missing values, declared deletion authority and passive freshness separately.
- [ ] Correlate member errors, alternate types, absence and partial successes. Preserve unaffected fields and recover independently (V720).
- [ ] Share only compatible reads. Verify per-ID reuse, settlement timing and terminal refusals (V721-V723).
- [ ] Prove access checks before reuse, invalidation during flight, one pending repair, retry budgets and positional error histories.
- [ ] Implement paging, membership, preloading, fresh coverage, gap repair and reconnect without passive network demand.

## 3. Deliver state and durable effects

- [ ] Implement Rust subscriptions, coherent snapshots, indexed dependencies, optimistic changes, rollback, bounded delivery and terminal precedence.
- [ ] Prove pull cancellation, competing readers, lease release and account isolation (V709-V712, V716, V717 and V719).
- [ ] Preserve unconsumed cancellation after a wake (V730, RED 41144639f). Restore live rows after an abandoned wake (V733, RED 2840bcf97).
- [ ] Preserve reader acquisition across abandonment. Check ordered items, temporary ID swaps and resync before accepting an offered item.
- [ ] Implement typed persistent commands, dependency ordering, claims, receipts, uncertainty, refusal and expiry. Prove no unsafe second send (V715).
- [ ] Preserve files, ownership and pending uploads. Cover staged sources, multipart resume, cancellation, replacement, abort debt and restart (V713).
- [ ] Verify Cable ordering, continuity, authentication, throttling and disconnect recovery. Verify cloud conflict, reset, erase and offline replay.
- [ ] Prove bounded memory, work proportional to affected data and zero idle polling. Check wakeups, SQL, sends and copies.

## 4. Accept the actual packages and upgrade

- [ ] Keep Swift and Kotlin limited to typed values and OS integration. Prove binding cancellation, delivery and disposal on both platforms.
- [ ] Verify Android API 23-29 fallbacks and API 30+ behavior. Check ABI linkage, TLS roots, key storage, notifications, background uploads and resume.
- [ ] Verify Apple targets, background expiration and resume. Build the Swift XCFramework without committing generated Swift.
- [ ] Install candidate packages on devices and simulators. Match native artifacts to the candidate. Measure build disk growth.
- [ ] Upgrade directly from every deployed 6.x format. Interrupt and resume each migration. Preserve sessions, local data, queues and files.
- [ ] Migrate consumers together. Exercise actual models, registration photos, offline writes, interrupted completion, repeated sends and logout.
- [ ] Halve p95 for the three frozen workloads on each platform. Reject reproducible regressions elsewhere. Retain raw distributions and resource measurements.
- [ ] Reconcile proof inventory, missing paths, public guides, examples, release notes and remaining review findings.
- [ ] Verify a clean integrated candidate and reproducible artifacts before requesting merge and release decisions.
