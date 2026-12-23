#!/usr/bin/env bash
set -euo pipefail

root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
bridge="$root/swift"
build="$root/target/ios-build"
targets=(aarch64-apple-darwin aarch64-apple-ios aarch64-apple-ios-sim x86_64-apple-darwin x86_64-apple-ios aarch64-apple-tvos aarch64-apple-tvos-sim)
[ "$#" -le 1 ] || { echo "usage: build_ios.sh [--check | --device | --ios]" >&2; exit 2; }
case "${1:-}" in
  --check) targets=(aarch64-apple-darwin aarch64-apple-ios-sim) ;;
  --device) targets=(aarch64-apple-ios) ;;
  --ios) targets=(aarch64-apple-ios aarch64-apple-ios-sim) ;;
  "") ;;
  *) echo "usage: build_ios.sh [--check | --device | --ios]" >&2; exit 2 ;;
esac
if [ "${DBLAYER_BUILD_TARGETS_ONLY:-0}" = 1 ]; then
  printf '%s\n' "${targets[@]}"
  exit 0
fi

host_path="$PATH"
export PATH="/opt/homebrew/opt/rustup/bin:$PATH"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-$(nproc 2>/dev/null || sysctl -n hw.ncpu)}" RUST_TEST_THREADS="${RUST_TEST_THREADS:-$(nproc 2>/dev/null || sysctl -n hw.ncpu)}"
export IPHONEOS_DEPLOYMENT_TARGET=17.0
export MACOSX_DEPLOYMENT_TARGET=14.0
export TVOS_DEPLOYMENT_TARGET=26.0

stamp="$build/SOURCE_HASH"
outputs=("$bridge/DBlayerFFI.xcframework" "$bridge/Sources/DBlayer/dblayer.swift")
for target in "${targets[@]}"; do outputs+=("$root/target/$target/release/libdblayer.a" "$build/$target/libdblayer.a"); done
if [ "$#" -eq 0 ]; then outputs+=("$build/macos/libdblayer.a" "$build/simulator/libdblayer.a"); fi
if bash "$root/scripts/native_source_hash.sh" --fresh "$stamp" ios "${targets[@]}" -- "${outputs[@]}"; then
  exit 0
fi
hash="$(bash "$root/scripts/native_source_hash.sh" ios "${targets[@]}")"

target_args=()
for target in "${targets[@]}"; do target_args+=(--target "$target"); done
cargo build --release -p dblayer-static --manifest-path "$root/Cargo.toml" "${target_args[@]}"

PATH="$host_path" bash "$root/scripts/build_bindgen.sh"
/bin/rm -rf "$build" "$bridge/DBlayerFFI.xcframework"
mkdir -p "$build/headers" "$bridge/Sources/DBlayer"

(cd -- "$root/core" && "$root/target/bindgen-bin/uniffi-bindgen" generate \
  --library "$root/target/${targets[0]}/release/libdblayer.a" --language swift --out-dir "$build/swift")

cp "$build/swift/dblayerFFI.h" "$build/headers/"
cp "$build/swift/dblayerFFI.modulemap" "$build/headers/module.modulemap"
cp "$build/swift/dblayer.swift" "$bridge/Sources/DBlayer/dblayer.swift"

sysroot="$(cd -- "$root" && rustc --print sysroot)"
host="$(cd -- "$root" && rustc -vV | awk '$1 == "host:" {print $2}')"
# Each slice keeps its SQLite names private, so a host that links system SQLite cannot capture them.
for target in "${targets[@]}"; do
  input="$root/target/$target/release/libdblayer.a"
  isolated="$build/$target"
  mkdir -p "$isolated"
  names="$(xcrun nm --no-llvm-bc -g -j "$input")"
  awk '/^_sqlite3_/ {print $1, "_dblayer" $1}' <<<"$names" | LC_ALL=C sort -u > "$isolated/sqlite.map"
  DYLD_LIBRARY_PATH="$sysroot/lib" "$sysroot/lib/rustlib/$host/bin/rust-objcopy" \
    --redefine-syms="$isolated/sqlite.map" "$input" "$isolated/libdblayer.a"
  names="$(xcrun nm --no-llvm-bc -g -j "$isolated/libdblayer.a")"
  defined="$(xcrun nm --no-llvm-bc -g -j -U "$isolated/libdblayer.a")"
  leaked="$(awk '/^_sqlite3_/' <<<"$names")"
  used="$(awk '/^_dblayer_sqlite3_/' <<<"$names" | LC_ALL=C sort -u)"
  provided="$(awk '/^_dblayer_sqlite3_/' <<<"$defined" | LC_ALL=C sort -u)"
  if [ -n "$leaked" ] || [ -z "$provided" ] || [ "$used" != "$provided" ]; then
    echo "build_ios.sh: $target: SQLite isolation failed: unprefixed names or missing definitions" >&2
    exit 1
  fi
done

arguments=()
if [ "$#" -eq 0 ]; then
  mkdir -p "$build/macos" "$build/simulator"
  lipo -create "$build/aarch64-apple-darwin/libdblayer.a" "$build/x86_64-apple-darwin/libdblayer.a" -output "$build/macos/libdblayer.a"
  lipo -create "$build/aarch64-apple-ios-sim/libdblayer.a" "$build/x86_64-apple-ios/libdblayer.a" -output "$build/simulator/libdblayer.a"
  libraries=("$build/macos/libdblayer.a" "$build/aarch64-apple-ios/libdblayer.a" "$build/simulator/libdblayer.a" "$build/aarch64-apple-tvos/libdblayer.a" "$build/aarch64-apple-tvos-sim/libdblayer.a")
else
  libraries=()
  for target in "${targets[@]}"; do libraries+=("$build/$target/libdblayer.a"); done
fi
for library in "${libraries[@]}"; do arguments+=(-library "$library" -headers "$build/headers"); done
xcodebuild -create-xcframework "${arguments[@]}" -output "$bridge/DBlayerFFI.xcframework"
printf '%s\n' "$hash" > "$stamp"
echo "xcframework: $bridge/DBlayerFFI.xcframework"
