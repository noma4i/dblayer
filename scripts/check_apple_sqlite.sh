#!/usr/bin/env bash
# P-BR-SQLITE: the host uses system SQLite first. DBLayer must still supply its own SQLite.
set -euo pipefail
framework="${1:-swift/DBlayerFFI.xcframework}"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cat > "$work/main.c" <<'C'
#include <stdint.h>
#include <sqlite3.h>
extern uint32_t ffi_dblayer_uniffi_contract_version(void);
int main(void) {
    return !sqlite3_libversion_number() || !ffi_dblayer_uniffi_contract_version();
}
C
for archive in "$framework"/ios-*/libdblayer.a; do
  case "$archive" in
    *-simulator/*) sdk=iphonesimulator; suffix=-simulator ;;
    *) sdk=iphoneos; suffix="" ;;
  esac
  sysroot=$(xcrun --sdk "$sdk" --show-sdk-path)
  archs=$(xcrun lipo -archs "$archive")
  for arch in $archs; do
    for mode in full stripped; do
      flags=()
      if [ "$mode" = stripped ]; then flags+=(-Wl,-dead_strip); fi
      xcrun clang -target "$arch-apple-ios17.0$suffix" -isysroot "$sysroot" "$work/main.c" \
        -lsqlite3 "$archive" ${flags[@]+"${flags[@]}"} -framework Security -framework Foundation \
        -framework SystemConfiguration -o "$work/client"
      xcrun dyld_info -imports "$work/client" > "$work/imports"
      imports=$(awk '$2 ~ /^_sqlite3_/ {print $2}' "$work/imports" | LC_ALL=C sort -u)
      if [ "$imports" != _sqlite3_libversion_number ]; then
        echo "$sdk $arch $mode: unexpected SQLite imports: $imports" >&2
        exit 1
      fi
      echo "$sdk $arch $mode: only the host imports system SQLite"
    done
  done
done
