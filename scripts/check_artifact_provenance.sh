#!/usr/bin/env bash
# C8: the generated bindings are changed only by the repository generator, no hand file owns ABI state next to them, and Git never tracks the generated dblayer.swift.
# --apple-inputs lists the hashes of the built tree files that the release compiles into the Swift binary.
set -uo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
name="check_artifact_provenance.sh"

check() {
  local tree="$1" failed=0
  for script in scripts/build_ios.sh scripts/generate_kotlin_bindings.sh; do
    if grep -nE '(^|[^[:alnum:]_])(awk|perl|sed|python3?)[[:space:]].*(dblayer\.(swift|kt)|generated)' "$tree/$script" > /dev/null; then
      echo "$name: $script rewrites generated output by text, move the edit into bindgen/src/patch" >&2
      failed=1
    fi
  done
  for file in swift/Sources/DBlayer/RustFutureHandle.swift kotlin/src/main/kotlin/com/noma4i/dblayer/RuntimeLane.kt kotlin/src/main/kotlin/com/noma4i/dblayer/ProcessOwner.kt; do
    if [ -e "$tree/$file" ]; then
      echo "$name: $file is hand ABI state, the generator owns it" >&2
      failed=1
    fi
  done
  [ -f "$tree/bindgen/src/patch/mod.rs" ] || { echo "$name: bindgen/src/patch/mod.rs is missing" >&2; failed=1; }
  local tracked
  tracked="$(git -C "$tree" ls-files -- swift/Sources/DBlayer/dblayer.swift)" || { echo "$name: git cannot list tracked files" >&2; return 1; }
  [ -z "$tracked" ] || { echo "$name: the generated dblayer.swift is tracked by Git" >&2; failed=1; }
  return "$failed"
}

apple_inputs() {
  (cd "$root/swift" && find DBlayerFFI.xcframework Sources/DBlayer -type f -print0 | LC_ALL=C sort -z | xargs -0 shasum -a 256)
}

selftest() {
  dir=""
  dir="$(mktemp -d)" || exit 1
  trap '[ -n "${dir:-}" ] && command rm -rf "$dir"' EXIT
  mkdir -p "$dir/scripts" "$dir/bindgen/src/patch"
  : > "$dir/bindgen/src/patch/mod.rs"
  git -C "$dir" init -q || exit 1
  printf 'cargo build\n' > "$dir/scripts/build_ios.sh"
  printf 'bindgen generate\n' > "$dir/scripts/generate_kotlin_bindings.sh"
  check "$dir" 2> /dev/null || { echo "$name: selftest: a clean tree failed" >&2; exit 1; }
  printf 'awk -f patch.awk "$generated" > out\n' >> "$dir/scripts/build_ios.sh"
  check "$dir" 2> /dev/null && { echo "$name: selftest: an awk patch of generated output passed" >&2; exit 1; }
  printf 'cargo build\n' > "$dir/scripts/build_ios.sh"
  mkdir -p "$dir/swift/Sources/DBlayer"
  : > "$dir/swift/Sources/DBlayer/RustFutureHandle.swift"
  check "$dir" 2> /dev/null && { echo "$name: selftest: a hand ABI file passed" >&2; exit 1; }
  command rm "$dir/swift/Sources/DBlayer/RustFutureHandle.swift"
  : > "$dir/swift/Sources/DBlayer/dblayer.swift"
  check "$dir" 2> /dev/null || { echo "$name: selftest: an untracked generated binding failed" >&2; exit 1; }
  git -C "$dir" add swift/Sources/DBlayer/dblayer.swift || exit 1
  check "$dir" 2> /dev/null && { echo "$name: selftest: a tracked generated binding passed" >&2; exit 1; }
  echo "$name: selftest ok"
}

case "${1:-}" in
  --selftest) selftest ;;
  --apple-inputs) apple_inputs ;;
  "") check "$root" ;;
  *) echo "$name: unknown argument: $1" >&2; exit 2 ;;
esac
