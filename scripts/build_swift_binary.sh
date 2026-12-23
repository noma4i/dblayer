#!/usr/bin/env bash
# Builds a static binary DBlayer.xcframework from an isolated DBlayerFFI.xcframework and the Swift sources.
# Reads <swift-root> only and writes only inside <fresh-output-dir>.
set -euo pipefail

fail() { printf 'build_swift_binary.sh: %s\n' "$*" >&2; exit 1; }

[ "$#" -eq 2 ] || { echo "usage: build_swift_binary.sh <swift-root> <fresh-output-dir>" >&2; exit 2; }
root="$1"
out="$2"
[[ "$root" = /* && "$out" = /* ]] || fail 'swift root and output must be absolute'

module=DBlayer
rust="$root/DBlayerFFI.xcframework"
sources="$root/Sources/$module"
[ -d "$rust" ] || fail "missing $rust"
[ -s "$sources/dblayer.swift" ] || fail "missing $sources/dblayer.swift"
case "$out/" in */../* | */./* | "$root"/*) fail "output must be a plain path outside the swift root: $out" ;; esac
while [ "$out" != / ] && [ "${out%/}" != "$out" ]; do out="${out%/}"; done
[ ! -L "$out" ] || fail "output is a symlink: $out"

repo="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
version="$(sed -n 's/^version = "\([^"]*\)".*/\1/p' "$repo/core/Cargo.toml" | head -n 1)"
[ -n "$version" ] || fail "no version in $repo/core/Cargo.toml"

if [ -e "$out" ]; then
  [ -d "$out" ] && [ -z "$(ls -A "$out")" ] || fail "output is not fresh: $out"
fi
mkdir -p "$out"
root="$(cd -- "$root" && pwd -P)"
out="$(cd -- "$out" && pwd -P)"
case "$out/" in "$root"/*) fail "output is inside the swift root: $out" ;; esac
rust="$root/DBlayerFFI.xcframework"
sources="$root/Sources/$module"
work="$out/build"
mkdir -p "$work/module-cache" "$work/tmp" "$out/slices"
export TMPDIR="$work/tmp"
export CLANG_MODULE_CACHE_PATH="$work/module-cache"

# The sources compile as they are: the binding imports the C module internally from the input headers,
# so the framework is pure Swift and ships no C header or module map.
swift_files=()
while IFS= read -r file; do swift_files+=("$file"); done < <(find "$sources" -type f -name '*.swift' | LC_ALL=C sort)

write_info_plist() {
  local plist="$1" supported="$2" minimum_key="$3" minimum="$4"
  cat > "$plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleExecutable</key><string>$module</string>
  <key>CFBundleIdentifier</key><string>com.noma4i.$module</string>
  <key>CFBundleInfoDictionaryVersion</key><string>6.0</string>
  <key>CFBundleName</key><string>$module</string>
  <key>CFBundlePackageType</key><string>FMWK</string>
  <key>CFBundleShortVersionString</key><string>$version</string>
  <key>CFBundleVersion</key><string>1</string>
  <key>CFBundleSupportedPlatforms</key><array><string>$supported</string></array>
  <key>$minimum_key</key><string>$minimum</string>
</dict>
</plist>
PLIST
}

frameworks=()
build_slice() {
  local input="$1" sdk suffix os minimum supported minimum_key versioned
  case "${input##*/}" in
    macos-arm64 | macos-arm64_x86_64)
      sdk=macosx os=macosx suffix='' minimum=14.0 versioned=1
      supported=MacOSX minimum_key=LSMinimumSystemVersion ;;
    ios-arm64)
      sdk=iphoneos os=ios suffix='' minimum=17.0 versioned=0
      supported=iPhoneOS minimum_key=MinimumOSVersion ;;
    ios-arm64-simulator | ios-arm64_x86_64-simulator)
      sdk=iphonesimulator os=ios suffix=-simulator minimum=17.0 versioned=0
      supported=iPhoneSimulator minimum_key=MinimumOSVersion ;;
    tvos-arm64)
      sdk=appletvos os=tvos suffix='' minimum=26.0 versioned=0
      supported=AppleTVOS minimum_key=MinimumOSVersion ;;
    tvos-arm64-simulator)
      sdk=appletvsimulator os=tvos suffix=-simulator minimum=26.0 versioned=0
      supported=AppleTVSimulator minimum_key=MinimumOSVersion ;;
    *) fail "unknown slice $input" ;;
  esac
  local header="$input/Headers/dblayerFFI.h" library="$input/libdblayer.a"
  [ -s "$header" ] || fail "missing $header"
  [ -s "$library" ] || fail "missing $library"

  local slice="${input##*/}"
  local parent="$out/slices/$slice" slice_work="$work/$slice"
  local framework="$out/slices/$slice/$module.framework"
  local content="$framework"
  mkdir -p "$parent" "$slice_work"
  if [ "$versioned" = 1 ]; then
    content="$framework/Versions/A"
    mkdir -p "$content/Resources"
    ln -s A "$framework/Versions/Current"
    local entry
    for entry in "$module" Modules Resources; do
      ln -s "Versions/Current/$entry" "$framework/$entry"
    done
  fi
  mkdir -p "$content/Modules/$module.swiftmodule"
  if [ "$versioned" = 1 ]; then
    write_info_plist "$content/Resources/Info.plist" "$supported" "$minimum_key" "$minimum"
  else
    write_info_plist "$content/Info.plist" "$supported" "$minimum_key" "$minimum"
  fi

  local sdk_path arch archs interface interfaces arch_work thin binaries
  sdk_path="$(xcrun --sdk "$sdk" --show-sdk-path)"
  archs="$(xcrun lipo -archs "$library")"
  local found expected=arm64
  case "${input##*/}" in *_x86_64*) expected='arm64 x86_64' ;; esac
  found="$(printf '%s\n' $archs | LC_ALL=C sort | tr '\n' ' ')"
  [ "$found" = "$expected " ] || fail "$library has architectures '$archs', expected '$expected'"
  binaries=()
  for arch in $archs; do
    arch_work="$slice_work/$arch"
    mkdir -p "$arch_work"
    interface="$content/Modules/$module.swiftmodule/$arch-apple-${os/macosx/macos}$suffix"
    xcrun --sdk "$sdk" swiftc \
      -swift-version 5 -O -whole-module-optimization -parse-as-library \
      -module-name "$module" -target "$arch-apple-$os$minimum$suffix" -sdk "$sdk_path" \
      -enable-library-evolution -I "$input/Headers" \
      -module-cache-path "$work/module-cache" \
      -emit-module -emit-module-path "$arch_work/$module.swiftmodule" \
      -emit-module-interface-path "$interface.swiftinterface" \
      -emit-private-module-interface-path "$interface.private.swiftinterface" \
      -emit-object -o "$arch_work/$module.o" \
      "${swift_files[@]}"
    [ -s "$interface.swiftinterface" ] || fail "no public interface $interface.swiftinterface"
    grep -q 'static let opener' "$interface.private.swiftinterface" ||
      fail "no Testing opener in $interface.private.swiftinterface"
    local emitted
    for emitted in "$interface.swiftinterface" "$interface.private.swiftinterface"; do
      ! grep -qE '^[^/]*\bimport[[:space:]]+dblayerFFI\b' "$emitted" || fail "$emitted imports dblayerFFI"
    done
    thin="$library"
    if [ "$archs" != "$arch" ]; then
      thin="$arch_work/libdblayer.a"
      xcrun lipo "$library" -thin "$arch" -output "$thin"
    fi
    xcrun --sdk "$sdk" libtool -static -o "$arch_work/$module.a" "$arch_work/$module.o" "$thin"
    binaries+=("$arch_work/$module.a")
  done
  xcrun lipo -create "${binaries[@]}" -output "$content/$module"
  frameworks+=(-framework "$framework")
  printf 'slice: %s (%s)\n' "$slice" "$archs"
}

for input in "$rust"/*/; do build_slice "${input%/}"; done
[ "${#frameworks[@]}" -gt 0 ] || fail "no slices in $rust"

xcodebuild -create-xcframework "${frameworks[@]}" -output "$out/$module.xcframework"

leaked="$(find "$out/$module.xcframework" -name '*.swift')"
[ -z "$leaked" ] || fail "Swift sources in the framework: $leaked"
shipped="$(find "$out/$module.xcframework" \( -name Headers -o -name '*.modulemap' -o -name '*.h' \))"
[ -z "$shipped" ] || fail "C headers in the framework: $shipped"

check_client() {
  local slice_dir="$1" check="$work/client" log
  mkdir -p "$check"
  printf 'import %s\nlet _ = DB.self\n' "$module" > "$check/positive.swift"
  printf 'import %s\nlet _ = RustBuffer.self\n' "$module" > "$check/negative.swift"
  local client=(xcrun --sdk macosx swiftc -typecheck -target arm64-apple-macos14.0 -F "$slice_dir")
  log="$check/positive.log"
  "${client[@]}" -module-cache-path "$check/positive-cache" "$check/positive.swift" > "$log" 2>&1 ||
    { cat "$log" >&2; fail "a client cannot use DB through 'import $module'"; }
  log="$check/negative.log"
  if "${client[@]}" -module-cache-path "$check/negative-cache" "$check/negative.swift" > "$log" 2>&1; then
    fail "C definitions are visible through 'import $module'"
  fi
  local expected="cannot find 'RustBuffer' in scope"
  # No 'grep -q' on a pipe: under pipefail its early exit can hide a match.
  if ! grep -q "error: $expected" "$log" || [ -n "$(grep 'error:' "$log" | grep -v "error: $expected")" ]; then
    cat "$log" >&2
    fail "unexpected client error, see $log"
  fi
  echo "client check: DB visible, RustBuffer hidden (${slice_dir##*/})"
}

for slice_dir in "$out/$module.xcframework"/macos-*; do
  [ ! -d "$slice_dir" ] || check_client "$slice_dir"
done
echo "xcframework: $out/$module.xcframework"
