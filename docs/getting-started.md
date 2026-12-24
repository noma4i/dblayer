# Getting started

## Requirements

Android 6 (API 23) or newer. Android uploads need Android 13 (API 33).

| Tool | Why |
| ---- | --- |
| Xcode (iOS 17+, tvOS 26+, macOS 14+) | Swift package and Apple builds |
| Homebrew `rustup` with targets `aarch64-apple-ios`, `aarch64-apple-ios-sim`, `x86_64-apple-ios`, `aarch64-apple-tvos`, `aarch64-apple-tvos-sim`, `aarch64-apple-darwin`, `x86_64-apple-darwin`, `aarch64-linux-android`, `x86_64-linux-android`, `armv7-linux-androideabi`, `i686-linux-android` | Rust core for every platform |
| Android NDK | Android libraries (linker `<triple>23-clang`) |
| JDK 17 and Gradle 9 | Kotlin module |

## Use a release

Add the selected release to SwiftPM:

```swift
.package(url: "https://github.com/noma4i/dblayer.git", exact: "X.Y.Z")
```

SwiftPM downloads the `DBlayer` product as a binary XCFramework and compiles `DBlayerTesting` from source. The app build needs no Rust toolchain.

Add the Maven repository and dependency to the Android project:

```kotlin
repositories {
    maven { url = uri("https://raw.githubusercontent.com/noma4i/dblayer/maven") }
}

dependencies {
    implementation("com.noma4i:dblayer:X.Y.Z")
}
```

Every release tag also has these compiled files on the [releases page](https://github.com/noma4i/dblayer/releases):

| Platform | File | Install |
| -------- | ---- | ------- |
| Swift | `DBlayer.xcframework.zip` | SwiftPM downloads it for the package above |
| Kotlin | `dblayer-android.zip` | Unzip into `kotlin/` |
| Models | `dblayer-gen-macos-universal` | Run as `dblayer-gen` |
| JVM tests on macOS | `make build-jvm` | Build the local JVM library |

`gh release download <tag> --repo noma4i/dblayer` fetches all files.

Use the `rustup` toolchain, not a plain `cargo` from Homebrew, because only `rustup` has the iOS and Android targets:

```sh
export PATH=/opt/homebrew/opt/rustup/bin:$PATH
```

## Build and check everything

```sh
bash scripts/check_dblayer.sh
```

It runs cheap checks first, including build modes, and stops on failure. The lanes except final run at the same time, and the steps inside a lane run in order. Android release builds contain arm64-v8a and armeabi-v7a. The device lane runs `cargo check` for the iOS device slice and for these two Android ABIs, and checks that `abiFilters` equal them. Swift tests use macOS and arm64 simulator slices. Every step has a time limit.

The workspace release profile uses optimization level 3, no LTO, one codegen unit, symbol stripping and panic unwinding.
It applies to Android and iOS builds. Panic unwinding remains enabled for UniFFI.
Android binding generation reads the static archive, which retains UniFFI metadata after the shared library loses its symbol table.
Native builds reuse their artifacts. `scripts/native_source_hash.sh` fingerprints the content of `core/src`, `gen/`, the manifests, `Cargo.lock`, `core/uniffi.toml`, the build scripts, the toolchain versions, the build flags in the environment and the target list.
The Android ABI libraries, the host library for Kotlin bindings and the iOS slices store the fingerprint next to the artifact. The iOS device check stores it in `target/ios-device-check.SOURCE_HASH`, the Android check in `target/android-check.SOURCE_HASH`.
When the stored fingerprint equals the current one and the artifacts exist, the step prints `native build skipped: inputs unchanged, fingerprint <hash>` and builds nothing. Any change of an input rebuilds, including the release profile in `Cargo.toml`.
See [Android R8 checks](android-r8.md) for the consumer rules.

The summary line counts CPU seconds of waited children plus the CPU of the processes below a java process (the single-use Gradle daemon and its test executors).

`bash scripts/check_dblayer.sh --fast` runs the cheap checks and only the steps of the touched directories (`core/`, `gen/`, `swift/`, `kotlin/`). `--list` prints the steps, `--only <lane>` runs one lane. Run the full check before a merge.

Single steps:

Apple builds set minimum deployment versions explicitly: iOS 17, tvOS 26 and macOS 14, including the bundled SQLite library.
The native build fingerprint includes these deployment versions.

| Command | Does |
| ------- | ---- |
| `cargo test` | Rust core and generator tests |
| `bash scripts/build_ios.sh` | Builds universal macOS and simulator slices, an arm64 iOS device slice, and Swift bindings |
| `bash scripts/build_ios.sh --device` | CI: builds only the iOS device release slice and Swift bindings |
| `bash scripts/build_ios.sh --ios` | Builds device and simulator release slices for an iOS app, no macOS slice |
| `bash scripts/build_ios.sh --check` | Builds macOS and arm64 simulator release slices for checks |
| `bash scripts/build_kotlin.sh --release` | CI: builds arm64-v8a and armeabi-v7a release libraries and Kotlin bindings. This is also the default |
| `bash scripts/build_kotlin.sh --abis` | Local development: explicitly builds all 4 Android ABIs and Kotlin bindings |
| `bash scripts/build_kotlin.sh --host` | Builds the host debug library and Kotlin bindings for JNA unit tests |
| `bash scripts/build_kotlin.sh --jvm` | Builds a universal macOS release library for JVM without changing Kotlin bindings |
| `bash scripts/generate_kotlin_bindings.sh --bindgen <uniffi-bindgen> --library <libdblayer.a, .rlib or .so> --config <uniffi.toml> --out <directory>` | Generates `dblayer.kt` from a built library. The `uniffi-bindgen` of this repository (`bindgen/`) makes every edit of the output, including `ProcessOwner.claim()`. Needs no DBlayer checkout layout: copy this one file and pass the paths. `build_kotlin.sh` uses it too |
| `bash scripts/build_kotlin.sh --check` | Runs `cargo check` for the release ABIs with the NDK linker environment, builds nothing and writes no bindings |
| `bash scripts/check_android_artifacts.sh` | Checks that `abiFilters` in `kotlin/build.gradle.kts` equal the release ABIs of `build_kotlin.sh` |
| `bash scripts/check_zoo.sh` | Finds duplicate mechanisms and names (see [architecture](architecture.md)) |
| `bash scripts/check_docs.sh` | Checks that paths mentioned in README and docs exist |
| `bash scripts/reclaim_target.sh` | Removes the build output of `dblayer` and `dblayer-gen` from `target` and prints its size before and after. Refuses while `cargo` runs |

## Typical app setup

1. Write your models in `.dbl` files ([models](models.md)).
2. Run `dblayer-gen` in your build to produce typed models and the model specification.
3. Create a transport with your GraphQL endpoint and an auth header.
4. Open the database with the models and the transport.
5. Register your GraphQL operations. Every mutation a model action names must be registered, or the write call throws `Invalid` and writes nothing ([sync state](sync-state.md)).
6. Use the generated model API: every read is live ([live data](live-data.md)).

Closing the database ends every stream and request. Close also waits until the database answers the local writes in progress.

## Schema changes

The open compares the database file with the build. A changed server model clears the whole server cache in one transaction: rows, query windows, list membership and tombstones of every server model, so no row keeps a reference to a cleared one. The server sends the rows again through sync. Models with `storage: :local` stay unless their own model changed. Values of `local: true` fields stay and land on the row when it comes back from the server (a changed model keeps a local value only when its field is a plain column with the same name and type in the old table; a removed field, a changed type and local keys inside an object field are lost).

A schema or internal format change recreates the tables in one transaction. The encrypted session state, queued operations and uploads with their files move into the new tables by the columns the old and the new layout share. A record that the new layout cannot store is not moved, and `openReport().dropped` names it by table, key and reason. Cached server rows are cleared and loaded again from the server. Queued operations and uploads are not part of that cache. Reopening preserves these values too. The credential stays in the application's Keychain or Keystore. An app or library update keeps the signed-in session. Explicit `sessionReset()` and confirmed logout clear the credential and its stored state.

DBLayer 6.x only. For the 7.0 refusal rules, see [recovery](recovery-7.md#opening-an-existing-file). In 6.x an unreadable or damaged file is deleted and created empty. Its WAL and shared-memory files and the adjacent `.files` and `.cache` directories are removed too. Unsent model writes in the deleted database are lost. A surviving credential without matching sequence state produces a visible error, without replacing the credential or sending a request. See [encrypted sessions](server-sync.md#encrypted-session).

A damaged saved session request or answer lets the database open, but session calls report a storage error. `sessionReset()` clears that error and the saved session. A valid interrupted first login resumes after opening. `interruptedSessionAnswer()` returns its answer once.

`openReport` names what the open discarded. `changedModels` lists changed declarations, and `resetModels` lists cleared models.

```swift
let report = try DB.openReport()
if let reason = report.recreated { log("database recreated: \(reason)") }
if !report.resetModels.isEmpty { log("models cleared: \(report.resetModels), changed: \(report.changedModels)") }
```

```kotlin
val report = DBlayer.openReport()
report.recreated?.let { log("database recreated: $it") }
if (report.resetModels.isNotEmpty()) log("models cleared: ${report.resetModels}, changed: ${report.changedModels}")
```

## Where to go next

- [Describing models](models.md)
- [Live data and queries](live-data.md)
- [Value bridge](value-bridge.md)
- [Writing data](writing-data.md)
- [Server sync](server-sync.md)
