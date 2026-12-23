#!/usr/bin/env bash
set -euo pipefail

root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
python3 - "$root" "$@" <<'PY'
from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
import os
import signal
signal.signal(signal.SIGINT, signal.SIG_DFL)
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import zipfile

source = Path(sys.argv[1])
release_script = source / "scripts/release.sh"
version = "1.2.3"
attachments = ["DBlayer.xcframework.zip", "dblayer-android.zip", "dblayer-gen-macos-universal"]
binding_path = "swift/Sources/DBlayer/dblayer.swift"
tvos_slices = ("tvos-arm64", "tvos-arm64-simulator")
slices = ("macos-arm64_x86_64", "ios-arm64_x86_64-simulator", "ios-arm64", *tvos_slices)
macos_binary = "DBlayer.xcframework/macos-arm64_x86_64/DBlayer.framework/DBlayer"
real_git = shutil.which("git")
pool = ThreadPoolExecutor(max_workers=8)


def run(command, cwd, env, expected=0, contains=None):
    result = subprocess.run(command, cwd=cwd, env=env, text=True, capture_output=True)
    output = result.stdout + result.stderr
    if result.returncode != expected:
        raise AssertionError(f"{command}: rc={result.returncode}, output={output}")
    if contains and contains not in output:
        raise AssertionError(f"{command}: expected {contains!r} in {output!r}")
    return result


def fixture(base, touch=None, manifest=True, detached_previous=False):
    repo = base / "repo"
    (repo / "scripts").mkdir(parents=True)
    shutil.copy2(release_script, repo / "scripts/release.sh")
    for helper in source.glob("scripts/check_release_receipt.*"):
        shutil.copy2(helper, repo / "scripts" / helper.name)
    for name in ("check_docs.sh", "check_zoo.sh"):
        (repo / "scripts" / name).write_text("#!/bin/sh\nexit 0\n")
    shutil.copy2(source / "scripts/check_legacy.sh", repo / "scripts/check_legacy.sh")
    shutil.copy2(source / "scripts/check_artifact_provenance.sh", repo / "scripts/check_artifact_provenance.sh")
    (repo / "scripts/check_sequences.sh").write_text("""#!/bin/sh
echo "check_sequences $*" >> "$TEST_EVENTS"
S="${STUB_SHA:-$RELEASE_SOURCE_SHA}"; R="${STUB_RUN:-$RELEASE_RUN_ID}"
case "${STUB_REPORT:-green}" in
  missing-file) ;;
  missing-lane) printf 'core\\t3\\t3\\t0\\tlog\\t'"$S"'\\t'"$R"'\\nswift\\t2\\t2\\t0\\tlog\\t'"$S"'\\t'"$R"'\\n' > "$1/sequences.tsv" ;;
  partial) printf 'core\\t3\\t3\\t0\\tlog\\t'"$S"'\\t'"$R"'\\nswift\\t2\\t1\\t0\\tlog\\t'"$S"'\\t'"$R"'\\nkotlin\\t2\\t2\\t0\\tlog\\t'"$S"'\\t'"$R"'\\n' > "$1/sequences.tsv" ;;
  zero) printf 'core\\t3\\t3\\t0\\tlog\\t'"$S"'\\t'"$R"'\\nswift\\t2\\t2\\t0\\tlog\\t'"$S"'\\t'"$R"'\\nkotlin\\t0\\t0\\t0\\tlog\\t'"$S"'\\t'"$R"'\\n' > "$1/sequences.tsv" ;;
  rc) printf 'core\\t3\\t3\\t1\\tlog\\t'"$S"'\\t'"$R"'\\nswift\\t2\\t2\\t0\\tlog\\t'"$S"'\\t'"$R"'\\nkotlin\\t2\\t2\\t0\\tlog\\t'"$S"'\\t'"$R"'\\n' > "$1/sequences.tsv" ;;
  *) printf 'core\\t3\\t3\\t0\\tlog\\t'"$S"'\\t'"$R"'\\nswift\\t2\\t2\\t0\\tlog\\t'"$S"'\\t'"$R"'\\nkotlin\\t2\\t2\\t0\\tlog\\t'"$S"'\\t'"$R"'\\n' > "$1/sequences.tsv" ;;
esac
[ "${STUB_SEQUENCES:-green}" = green ] || { echo "sequences: lane core red" >&2; exit 1; }
""")
    (repo / "scripts/check_consumers.sh").write_text("""#!/bin/sh
echo "check_consumers $*" >> "$TEST_EVENTS"
S="${STUB_SHA:-$RELEASE_SOURCE_SHA}"; R="${STUB_RUN:-$RELEASE_RUN_ID}"
[ -z "${STUB_MOVE_HEAD:-}" ] || git commit -q --allow-empty -m "${STUB_MOVE_SUBJECT:-Moved during the run}"
case "${STUB_CONSUMER_REPORT:-green}" in
  missing-file) ;;
  missing-lane) printf 'ios\\t0\\tlog\\t'"$S"'\\t'"$R"'\\n' > "$1/consumers.tsv" ;;
  rc) printf 'ios\\t0\\tlog\\t'"$S"'\\t'"$R"'\\nandroid\\t1\\tlog\\t'"$S"'\\t'"$R"'\\n' > "$1/consumers.tsv" ;;
  *) printf 'ios\\t0\\tlog\\t'"$S"'\\t'"$R"'\\nandroid\\t0\\tlog\\t'"$S"'\\t'"$R"'\\n' > "$1/consumers.tsv" ;;
esac
selected=""; previous=""
for argument in "$@"; do
  [ "$previous" != --lane ] || selected="$selected,$argument"
  previous="$argument"
done
if [ -n "$selected" ] && [ -f "$1/consumers.tsv" ]; then
  awk -F '\\t' -v lanes="$selected," 'index(lanes, "," $1 ",")' "$1/consumers.tsv" > "$1/selected.tsv"
  mv "$1/selected.tsv" "$1/consumers.tsv"
fi
[ "${STUB_CONSUMERS:-green}" = green ] || { echo "consumers: lane ios red" >&2; exit 1; }
""")
    if manifest:
        (repo / "core/src/ffi/selftest").mkdir(parents=True)
        (repo / "core/src/ffi/selftest/manifest.tsv").write_text("version\t1\nid\taliases\tlane\ttest\tstate\ts1\tprovenance\n" + "".join(f"{n}\t\t{lane}\tT.{lane}{n}\tx\tx\tx\n" for lane, count in (("core", 3), ("swift", 2), ("kotlin", 2)) for n in range(count)))
    (repo / "scripts/build_ios.sh").write_text("""#!/bin/bash
mkdir -p swift/DBlayerFFI.xcframework/{macos-arm64_x86_64,ios-arm64_x86_64-simulator,ios-arm64,tvos-arm64,tvos-arm64-simulator} swift/Sources/DBlayer
printf '%s' "${STUB_BINDING:-generated-bindings}" > swift/Sources/DBlayer/dblayer.swift
printf info > swift/DBlayerFFI.xcframework/Info.plist
printf binary > swift/DBlayerFFI.xcframework/macos-arm64_x86_64/libdblayer.a
printf binary > swift/DBlayerFFI.xcframework/ios-arm64_x86_64-simulator/libdblayer.a
printf binary > swift/DBlayerFFI.xcframework/ios-arm64/libdblayer.a
printf binary > swift/DBlayerFFI.xcframework/tvos-arm64/libdblayer.a
printf binary > swift/DBlayerFFI.xcframework/tvos-arm64-simulator/libdblayer.a
""")
    (repo / "scripts/build_kotlin.sh").write_text("""#!/bin/bash
mkdir -p kotlin/src/main/jniLibs/{arm64-v8a,armeabi-v7a,x86_64,x86} kotlin/src/main/kotlin/com/noma4i/dblayer
for abi in arm64-v8a armeabi-v7a x86_64 x86; do printf so > "kotlin/src/main/jniLibs/$abi/libdblayer.so"; done
printf bindings > kotlin/src/main/kotlin/com/noma4i/dblayer/dblayer.kt
""")
    (repo / "scripts/build_swift_binary.sh").write_text("""#!/bin/bash
set -eu
echo "build_swift_binary $*" >> "$TEST_EVENTS"
[ -s "$1/DBlayerFFI.xcframework/Info.plist" ] && [ -s "$1/Sources/DBlayer/dblayer.swift" ]
[ ! -e "$2" ]
for slice in macos-arm64_x86_64 ios-arm64_x86_64-simulator ios-arm64 tvos-arm64 tvos-arm64-simulator; do
  [ "$slice" != "${STUB_MISSING_SLICE:-}" ] || continue
  framework="$2/DBlayer.xcframework/$slice/DBlayer.framework"
  mkdir -p "$framework"
  case "$slice" in
    macos-*)
      mkdir -p "$framework/Versions/A"
      printf binary > "$framework/Versions/A/DBlayer"
      ln -s A "$framework/Versions/Current"
      ln -s Versions/Current/DBlayer "$framework/DBlayer" ;;
    *) printf binary > "$framework/DBlayer" ;;
  esac
done
printf info > "$2/DBlayer.xcframework/Info.plist"
[ -z "${STUB_RAW_SWIFT:-}" ] || printf source > "$2/DBlayer.xcframework/dblayer.swift"
""")
    for path in (repo / "scripts/build_ios.sh", repo / "scripts/build_kotlin.sh"):
        path.chmod(0o755)
    (repo / "swift/Sources/DBlayer").mkdir(parents=True)
    (repo / "swift/Sources/DBlayerTesting").mkdir(parents=True)
    (repo / "swift/Sources/DBlayerTesting/Test.swift").write_text("public struct Test {}\n")
    (repo / "swift/Sources/DBlayer/dblayer.swift").write_text("bindings")
    (repo / "core").mkdir(exist_ok=True)
    (repo / "core/Cargo.toml").write_text('[package]\nname = "dblayer"\nversion = "1.2.2"\n')
    (repo / "Cargo.toml").write_text('[workspace]\nmembers = ["core"]\n')
    (repo / ".gitignore").write_text("target/\nkotlin/src/main/\nswift/DBlayerFFI.xcframework/\nswift/Sources/DBlayer/dblayer.swift\n")
    (repo / "CHANGELOG.md").write_text("## 1.2.2 - 2026-10-28\n\n## Unreleased\n")
    (repo / "Package.swift").write_text("old package\n")
    subprocess.run([real_git, "init", "-b", "master", str(repo)], check=True, capture_output=True)
    subprocess.run([real_git, "-C", str(repo), "config", "user.name", "Release Test"], check=True)
    subprocess.run([real_git, "-C", str(repo), "config", "user.email", "release@example.invalid"], check=True)
    subprocess.run([real_git, "-C", str(repo), "remote", "add", "origin", "https://example.invalid/dblayer.git"], check=True)
    subprocess.run([real_git, "-C", str(repo), "add", "."], check=True)
    subprocess.run([real_git, "-C", str(repo), "commit", "-m", "Release 1.2.2" if detached_previous else "Source baseline"], check=True, capture_output=True)
    subprocess.run([real_git, "-C", str(repo), "tag", "1.2.2"], check=True)
    if detached_previous:
        package = subprocess.check_output([real_git, "-C", str(repo), "commit-tree", "HEAD^{tree}", "-p", "HEAD", "-m", "Package release 1.2.2"], text=True).strip()
        subprocess.run([real_git, "-C", str(repo), "tag", "-f", "1.2.2", package], check=True, capture_output=True)
    (repo / "core/Cargo.toml").write_text(f'[package]\nname = "dblayer"\nversion = "{version}"\n')
    (repo / "CHANGELOG.md").write_text(f"## {version} - 2026-10-29\n\n### Fixed\n- Release selftest.\n\n## Unreleased\n")
    if touch:
        (repo / touch).parent.mkdir(parents=True, exist_ok=True)
        (repo / touch).write_text("changed\n")
        subprocess.run([real_git, "-C", str(repo), "add", touch], check=True)
    subprocess.run([real_git, "-C", str(repo), "add", "core/Cargo.toml", "CHANGELOG.md"], check=True)
    subprocess.run([real_git, "-C", str(repo), "commit", "-m", f"Release {version}"], check=True, capture_output=True)
    bin_dir = base / "bin"
    bin_dir.mkdir()
    events = base / "events"
    stubs = {
        "git": '''#!/usr/bin/env python3
import os, subprocess, sys
a=sys.argv[1:]
with open(os.environ["TEST_EVENTS"],"a") as f: f.write("git " + " ".join(a) + "\\n")
command = a[2:] if a and a[0] == "-C" else a
if command and command[0] == "write-tree" and os.environ.get("STUB_COMMIT_EXTRA"):
    blob = subprocess.check_output([os.environ["REAL_GIT"], "hash-object", "-w", "--stdin"], input=b"extra\\n").decode().strip()
    subprocess.run([os.environ["REAL_GIT"], "update-index", "--add", "--cacheinfo", f"100644,{blob},{os.environ['STUB_COMMIT_EXTRA']}"], check=True)
if command and command[0] in ("clone", "fetch", "pull", "push"): sys.exit(0)
if command[:1] == ["tag"] and len(command) == 3 and not command[1].startswith("-") and os.environ.get("STUB_AFTER_TAG"):
    rc = subprocess.run([os.environ["REAL_GIT"], *a]).returncode
    subprocess.run([os.environ["REAL_GIT"], *(a[:2] if a[0] == "-C" else []), "commit", "-q", "--allow-empty", "-m", "Foreign commit after the tag"], check=True)
    sys.exit(rc)
if command and command[0] == os.environ.get("STUB_GIT_FAIL"): sys.exit(3)
if a[:2] == ["ls-remote", "--heads"]: sys.exit(0)
if a[:2] == ["remote", "get-url"]: print("https://example.invalid/dblayer.git"); sys.exit(0)
if command and command[0] == "commit-tree" and os.environ.get("STUB_REPARENT"):
    a[a.index("-p") + 1] = subprocess.check_output([os.environ["REAL_GIT"], "rev-list", "--max-parents=0", "HEAD"], text=True).strip()
rc = subprocess.run([os.environ["REAL_GIT"], *a]).returncode
sys.exit(rc)
''',
        "cargo": '''#!/usr/bin/env python3
import pathlib, sys
a=sys.argv[1:]
for i, arg in enumerate(a):
    if arg == "--target":
        p=pathlib.Path("target")/a[i+1]/"release/dblayer-gen"; p.parent.mkdir(parents=True,exist_ok=True); p.write_text("generator")
''',
        "lipo": '''#!/usr/bin/env python3
import pathlib, sys
a=sys.argv[1:]
if a[0] == "-create": pathlib.Path(a[a.index("-output")+1]).write_text("generator")
elif not pathlib.Path(a[-1]).is_file(): sys.exit("lipo: cannot open input file " + a[-1])
elif a[0] == "-info": print("Architectures in the fat file: arm64 x86_64")
elif a[0] == "-archs": print("arm64" if any(f"/{name}/" in a[-1] for name in ("ios-arm64", "tvos-arm64", "tvos-arm64-simulator")) else "arm64 x86_64")
''',
        "gradle": '''#!/usr/bin/env python3
import io, os, pathlib, sys, zipfile
a=sys.argv[1:]; stage=pathlib.Path(next(x.split("=",1)[1] for x in a if x.startswith("-PstagingRepo=")))
d=stage/"com/noma4i/dblayer/1.2.3"; d.mkdir(parents=True,exist_ok=True)
(d/"dblayer-1.2.3.pom").write_text("pom"); (d/"dblayer-1.2.3.module").write_text("{}")
jar=io.BytesIO()
with zipfile.ZipFile(jar,"w") as classes: classes.writestr(zipfile.ZipInfo("com/noma4i/dblayer/Database.class"),"class")
with zipfile.ZipFile(d/"dblayer-1.2.3.aar","w") as archive:
 archive.writestr(zipfile.ZipInfo("classes.jar"),jar.getvalue())
 for abi in ("arm64-v8a","armeabi-v7a","x86_64","x86"): archive.writestr(zipfile.ZipInfo(f"jni/{abi}/libdblayer.so"),"so")
mode=os.environ.get("STUB_FIXTURES", "full")
if mode != "missing":
 jar=io.BytesIO()
 with zipfile.ZipFile(jar,"w") as classes:
  for name in ("DBlayerTestingApi", "MockTransport"):
   if mode not in ("empty", name): classes.writestr(zipfile.ZipInfo(f"com/noma4i/dblayer/{name}.class"), "class")
 target=d/"dblayer-1.2.3-test-fixtures.aar"
 if mode == "corrupt-aar": target.write_bytes(b"invalid zip")
 else:
  with zipfile.ZipFile(target,"w") as archive:
   archive.writestr(zipfile.ZipInfo("AndroidManifest.xml"), "manifest")
   if mode != "missing-jar": archive.writestr(zipfile.ZipInfo("classes.jar"),b"invalid zip" if mode == "corrupt-jar" else jar.getvalue())
''',
        "swift": '''#!/usr/bin/env python3
import hashlib, pathlib, sys
a=sys.argv[1:]
if a[:2] == ["package", "compute-checksum"]: print(hashlib.sha256(pathlib.Path(a[-1]).read_bytes()).hexdigest())
else: print("{}")
''',
        "xcodebuild": '''#!/bin/sh
exit 97
''',
        "gh": '''#!/usr/bin/env python3
import os, pathlib, shutil, sys
a=sys.argv[1:]; root=pathlib.Path(os.environ["TEST_ROOT"]); stage=root/"target/release-1.2.3"
with open(os.environ["TEST_EVENTS"],"a") as f: f.write("gh " + " ".join(a) + "\\n")
if a[:2] == ["release", "view"] and "--json" not in a: sys.exit(1)
if a[:2] == ["release", "view"]: print("\\n".join(["DBlayer.xcframework.zip","dblayer-android.zip","dblayer-gen-macos-universal"]))
if a[:2] == ["release", "download"]:
 d=pathlib.Path(a[a.index("--dir")+1]); d.mkdir(exist_ok=True)
 for n in ("DBlayer.xcframework.zip","dblayer-android.zip","dblayer-gen-macos-universal"): shutil.copy2(stage/n,d/n)
''',
    }
    for name, text in stubs.items():
        path = bin_dir / name
        path.write_text(text)
        path.chmod(0o755)
    bash_env = base / "bash_env"
    bash_env.write_text("cargo() { while [ \"$#\" -gt 0 ]; do if [ \"$1\" = --target ]; then mkdir -p \"target/$2/release\"; printf generator > \"target/$2/release/dblayer-gen\"; fi; shift; done; }\nxcodebuild() { return 97; }\nexport -f cargo xcodebuild\n")
    env = dict(os.environ, PATH=f"{bin_dir}:{os.environ['PATH']}", BASH_ENV=str(bash_env), REAL_GIT=real_git, TEST_ROOT=str(repo), TEST_EVENTS=str(events), GRADLE=str(bin_dir / "gradle"))
    external = base / "consumer.input"
    external.write_text("candidate")
    ref = subprocess.check_output([real_git, "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    env.update(CONSUMER_REPO=str(repo), CONSUMER_IOS_REF=ref, CONSUMER_ANDROID_REF=ref, CONSUMER_IOS_COMMAND="echo ios", CONSUMER_ANDROID_COMMAND="echo android", CONSUMER_INPUTS_IOS=str(external), CONSUMER_INPUTS_ANDROID=str(external))
    return repo, env


with tempfile.TemporaryDirectory(prefix="dblayer-release-modes-") as directory:
    base = Path(directory)
    def amend_with(repo, name, text):
        (repo / name).parent.mkdir(parents=True, exist_ok=True)
        (repo / name).write_text(text)
        subprocess.run([real_git, "-C", str(repo), "add", name], check=True)
        subprocess.run([real_git, "-C", str(repo), "commit", "-q", "--amend", "--no-edit"], check=True, capture_output=True)

    def assert_no_release(repo, env, events_file, foreign=0):
        events = events_file.read_text().splitlines() if events_file.exists() else []
        assert not any(line.startswith("gh ") or line.startswith("git push ") for line in events), events
        tags = subprocess.check_output([real_git, "-C", str(repo), "tag", "--list", version], text=True).strip()
        assert tags == "", f"tag {version} exists after a refusal"
        subjects = subprocess.check_output([real_git, "-C", str(repo), "log", "--format=%s"], text=True).splitlines()
        assert subjects.count(f"Package release {version}") == foreign, subjects

    boundary = "core/src/lifecycle/state.rs"

    def lock_fixture(name):
        repo, env = fixture(base / name)
        (repo / "target/release.lock").mkdir(parents=True)
        return repo, env, repo / "target/release.lock"

    def block_1():
        repo, env = fixture(base)
        run(["bash", "scripts/release.sh", version], repo, env, contains="Package.swift to be written:")
        stage = repo / "target/release-1.2.3"
        assert sorted(path.name for path in stage.iterdir()) == sorted(attachments + ["SHA256SUMS", "SOURCE", "APPLE_INPUTS", "NOTES.md", "RECEIPT.json", "sequences.tsv", "maven"])
        with zipfile.ZipFile(stage / "DBlayer.xcframework.zip") as archive:
            assert all(f"DBlayer.xcframework/{name}/DBlayer.framework/DBlayer" in archive.namelist() for name in slices), archive.namelist()
            assert stat.S_ISLNK(archive.getinfo(macos_binary).external_attr >> 16), "the macOS framework lost its symlinks"
            assert not any(name.endswith(".swift") for name in archive.namelist()), archive.namelist()
        assert (stage / "maven/com/noma4i/dblayer/1.2.3/dblayer-1.2.3-test-fixtures.aar").is_file()
        receipt = json.loads((stage / "RECEIPT.json").read_text())
        assert receipt["sequences"] == {"core": {"listed": 3, "passed": 3, "rc": "0"}, "swift": {"listed": 2, "passed": 2, "rc": "0"}, "kotlin": {"listed": 2, "passed": 2, "rc": "0"}}, receipt
        assert receipt["consumers"] == "not-required" and receipt["consumer_lanes"] == {}, receipt
        assert sorted(receipt["artifacts_sha256"]) == sorted(attachments), receipt
        assert len(receipt["manifest_sha256"]) == 64
        assert not any(line.startswith("check_consumers ") for line in (base / "events").read_text().splitlines()), "consumers ran without a boundary change"
        assert subprocess.check_output([real_git, "-C", str(repo), "log", "-1", "--format=%s"], text=True).strip() == f"Release {version}"
        dry_events = (base / "events").read_text().splitlines()
        assert not any(line.startswith("gh ") or line.startswith("git push ") for line in dry_events), dry_events
        print("ok dry run stages three release files without publishing")
        (repo / "swift/Sources/DBlayer/dblayer.swift").write_bytes(b"dirty binding")
        source_head = subprocess.check_output([real_git, "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
        source_manifest = (repo / "Package.swift").read_bytes()
        run(["bash", "scripts/release.sh", version, "--publish"], repo, dict(env, STUB_BINDING="fresh binding"))
        assert not subprocess.check_output([real_git, "-C", str(repo), "log", "--all", "--format=%H", "--", binding_path], text=True).strip(), "a commit or tag carries the generated binding"
        assert (repo / "swift/Sources/DBlayer/dblayer.swift").read_bytes() == b"fresh binding"
        assert (repo / "Package.swift").read_bytes() != source_manifest
        assert not subprocess.check_output([real_git, "-C", str(repo), "ls-files", "--", "swift/Sources/DBlayer/dblayer.swift"], text=True).strip()
        assert not subprocess.check_output([real_git, "-C", str(repo), "status", "--porcelain"], text=True).strip()
        point_head = subprocess.check_output([real_git, "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
        assert point_head != source_head
        assert subprocess.check_output([real_git, "-C", str(repo), "log", "-1", "--format=%s"], text=True).strip() == f"Point the package manifest at {version}"
        assert subprocess.check_output([real_git, "-C", str(repo), "rev-parse", "HEAD^"], text=True).strip() == source_head
        assert subprocess.check_output([real_git, "-C", str(repo), "diff-tree", "--no-commit-id", "--name-only", "-r", "HEAD"], text=True).splitlines() == ["Package.swift"]
        assert subprocess.check_output([real_git, "-C", str(repo), "show", "HEAD:Package.swift"]) == subprocess.check_output([real_git, "-C", str(repo), "show", f"{version}:Package.swift"])
        assert (repo / "Package.swift").read_bytes() == subprocess.check_output([real_git, "-C", str(repo), "show", f"{version}:Package.swift"])
        print("ok publish creates one manifest commit on master and leaves the binding untracked")
        assert subprocess.check_output([real_git, "-C", str(repo), "rev-parse", f"{version}^"], text=True).strip() == source_head
        assert subprocess.check_output([real_git, "-C", str(repo), "diff-tree", "--no-commit-id", "--name-only", "-r", version], text=True).splitlines() == ["Package.swift"]
        sums = [line.split("  ", 1)[1] for line in (stage / "SHA256SUMS").read_text().splitlines()]
        assert sorted(sums) == sorted(attachments), sums
        assert (stage / "NOTES.md").read_text() == "\n### Fixed\n- Release selftest.\n\n"
        first_package = subprocess.check_output([real_git, "-C", str(repo), "show", f"{version}:Package.swift"])
        assert b"https://github.com/noma4i/dblayer/releases/download/1.2.3/DBlayer.xcframework.zip" in first_package
        assert b'.binaryTarget(\n      name: "DBlayer",' in first_package and b'path: "swift/Sources/DBlayerTesting"' in first_package, first_package
        assert b'platforms: [.iOS(.v17), .tvOS("26.0"), .macOS(.v14)],' in first_package, first_package
        assert b"dblayerFFI" not in first_package and b'path: "swift/Sources/DBlayer"' not in first_package, first_package
        package_head = subprocess.check_output([real_git, "-C", str(repo), "rev-parse", version + "^{commit}"], text=True).strip()
        run(["bash", "scripts/release.sh", version, "--publish"], repo, env)
        assert subprocess.check_output([real_git, "-C", str(repo), "show", f"{version}:Package.swift"]) == first_package
        assert subprocess.check_output([real_git, "-C", str(repo), "rev-parse", "HEAD"], text=True).strip() == point_head
        subjects = subprocess.check_output([real_git, "-C", str(repo), "log", "--format=%s", "1.2.2..HEAD"], text=True)
        assert subjects.splitlines().count(f"Point the package manifest at {version}") == 1
        assert subjects.splitlines().count(f"Package release {version}") == 0
        assert subjects.splitlines().count("Stop tracking the generated Swift binding") == 0
        assert subprocess.check_output([real_git, "-C", str(repo), "rev-parse", version + "^{commit}"], text=True).strip() == package_head
        assert subprocess.check_output([real_git, "-C", str(repo), "cat-file", "-t", version], text=True).strip() == "commit"
        events = (base / "events").read_text().splitlines()
        head_now = subprocess.check_output([real_git, "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
        package_now = package_head
        assert f"git push origin {source_head}:refs/heads/master" in events and f"git push origin {head_now}:refs/heads/master" in events and f"git push origin {package_now}:refs/tags/{version}" in events, events
        assert f"git push origin {source_head}:refs/tags/release-{version}" in events, events
        assert subprocess.check_output([real_git, "-C", str(repo), "rev-parse", f"release-{version}^{{commit}}"], text=True).strip() == source_head
        print("ok the Release commit on master carries the tag release-X.Y.Z")
        assert any(line.startswith("git -C ") and line.endswith("push -u origin maven") for line in events), events
        assert any(line.startswith("gh release create 1.2.3 ") and all(name in line for name in attachments) for line in events), events
        assert any(line.startswith("gh release download 1.2.3 ") for line in events), events
        assert sum(line.startswith("build_swift_binary ") for line in events) == 1, "a reused stage rebuilt the Swift binary"
        print("ok publish uses three checksummed files and repeat reuses the tagged package commit")
        print("ok release tag is a lightweight tag")
        subprocess.run([real_git, "-C", str(repo), "tag", "-d", version], check=True, capture_output=True)
        run(["bash", "scripts/release.sh", version, "--publish"], repo, env)
        assert subprocess.check_output([real_git, "-C", str(repo), "rev-parse", version + "^{commit}"], text=True).strip() == package_head
        assert subprocess.check_output([real_git, "-C", str(repo), "rev-parse", "HEAD"], text=True).strip() == point_head
        assert not subprocess.check_output([real_git, "-C", str(repo), "status", "--porcelain"], text=True).strip()
        print("ok a rerun after the tag was deleted reuses the package commit and leaves master unchanged")

    def block_2():
        next_release, next_env = fixture(base / "detached-previous", detached_previous=True)
        run(["bash", "scripts/release.sh", version, "--publish"], next_release, next_env)
        assert subprocess.check_output([real_git, "-C", str(next_release), "log", "-1", "--format=%s"], text=True).strip() == f"Point the package manifest at {version}"
        assert subprocess.check_output([real_git, "-C", str(next_release), "rev-parse", f"{version}^"], text=True).strip() == subprocess.check_output([real_git, "-C", str(next_release), "rev-parse", "HEAD^"], text=True).strip()
        print("ok the next release finds a previous package tag outside master")

    def block_3():
        wrong, wrong_env = fixture(base / "wrong")
        subprocess.run([real_git, "-C", str(wrong), "commit", "--amend", "-m", "Release 9.9.9"], check=True, capture_output=True)
        run(["bash", "scripts/release.sh", "9.9.9"], wrong, wrong_env, expected=1, contains="core version does not match")
        print("ok wrong version is rejected")
        dirty, dirty_env = fixture(base / "dirty")
        (dirty / "Package.swift").write_text("dirty")
        run(["bash", "scripts/release.sh", version], dirty, dirty_env, expected=1, contains="working tree is not clean")
        assert not (dirty / "target/release.lock").exists(), "the lock stayed after a refusal"
        print("ok dirty tracked file is rejected and releases the lock")

    def block_4():
        def legacy_case(case):
            label, name, text, message = case
            repo_red, env_red = fixture(base / ("red-" + name.replace("/", "-")))
            amend_with(repo_red, name, text)
            run(["bash", "scripts/release.sh", version], repo_red, env_red, expected=1, contains=message)
            assert not (repo_red / "target/release-1.2.3").exists(), f"{label}: the stage was built after a red check_legacy"
            return f"ok release refuses {label} before any build"

        stale, stale_env = fixture(base / "stale-manifest")
        amend_with(stale, "Package.swift", "newer manifest\n")
        for flags in ([], ["--publish"]):
            run(["bash", "scripts/release.sh", version, *flags], stale, stale_env, expected=1, contains="Package.swift on master differs from the manifest of 1.2.2")
        assert not (stale / "target/release-1.2.3").exists(), "the stage was built with a stale master manifest"
        print("ok a stale master manifest refuses the dry run and the publish before any build")

        for line in pool.map(legacy_case, (
            ("a legacy line", "core/src/extra.rs", "// one legacy line\n", "1 legacy lines or files, 0 development-file references or files"),
            ("a legacy file name", "core/src/shim.rs", "pub fn a() {}\n", "1 legacy lines or files, 0 development-file references or files"),
            ("a development file", "CLAUDE.md", "notes\n", "0 legacy lines or files, 1 development-file references or files"),
            ("a plans reference", "core/src/p.rs", "// see .claude/plans/a.md\n", "0 legacy lines or files, 1 development-file references or files"),
            ("a hooks reference", "core/src/h.rs", "// see .claude/hooks/review.sh\n", "0 legacy lines or files, 1 development-file references or files"),
            ("a full-suite reference", "core/src/fs.rs", "// run .claude/full-suite\n", "0 legacy lines or files, 1 development-file references or files"),
            ("a notes reference", "core/src/n.rs", "let n = \".claude/notes.md\";\n", "0 legacy lines or files, 1 development-file references or files"),
            ("COMPAT", "core/src/c.rs", "// COMPAT\n", "1 legacy lines or files, 0 development-file references or files"),
            ("a spaced flush", "core/src/f.rs", "pub fn flush () {}\n", "1 legacy lines or files, 0 development-file references or files"),
            ("a sync root import", "core/src/s.rs", "use crate::sync;\n", "1 legacy lines or files, 0 development-file references or files"),
        )):
            print(line)
        compatible, compatible_env = fixture(base / "compatible")
        amend_with(compatible, "core/src/ok.rs", "// Compatible with the server\n")
        run(["bash", "scripts/release.sh", version], compatible, compatible_env, contains="check_legacy: ok")
        print("ok release continues on a clean tree and Compatible is allowed")
        broken, broken_env = fixture(base / "broken")
        run(["bash", "scripts/check_legacy.sh", "count", str(broken), "no-such-ref"], broken, broken_env, expected=2, contains="git grep failed")
        print("ok a git failure is not a zero count")
        def git_failure_case(failing):
            git_red, git_red_env = fixture(base / f"git-{failing}")
            run(["bash", "scripts/release.sh", version], git_red, dict(git_red_env, STUB_GIT_FAIL=failing), expected=1, contains="check_legacy failed")
            assert not (git_red / "target/release-1.2.3").exists(), f"git {failing} failure: the stage was built after a failed check_legacy"
            git_events = (base / f"git-{failing}/events").read_text().splitlines()
            assert not any(line.startswith("gh ") or line.startswith("git push ") for line in git_events), git_events
            return f"ok release refuses when git {failing} fails inside check_legacy"

        for line in pool.map(git_failure_case, ("grep", "ls-tree")):
            print(line)

    def block_5():
        incomplete, incomplete_env = fixture(base / "incomplete")
        stage = incomplete / "target/release-1.2.3"
        stage.mkdir(parents=True)
        (stage / "DBlayer.xcframework.zip").write_text("partial")
        (stage / "SHA256SUMS").write_text("partial")
        (stage / "SOURCE").write_text(subprocess.check_output([real_git, "-C", str(incomplete), "rev-parse", "HEAD"], text=True))
        run(["bash", "scripts/release.sh", version], incomplete, incomplete_env, expected=1, contains="incomplete existing output")
        print("ok incomplete stage of the same source is rejected")
        (stage / "SOURCE").write_text("other\n")
        run(["bash", "scripts/release.sh", version], incomplete, incomplete_env, contains="Package.swift to be written:")
        assert len(list((incomplete / "target").glob("release-1.2.3.stale-other-*"))) == 1 and (stage / "SOURCE").read_text().strip() == subprocess.check_output([real_git, "-C", str(incomplete), "rev-parse", "HEAD"], text=True).strip()
        print("ok a stage of another source is moved aside and built again")

    def block_6():
        for mode in ("missing", "empty", "DBlayerTestingApi", "MockTransport", "corrupt-aar", "missing-jar", "corrupt-jar"):
            missing, missing_env = fixture(base / f"fixtures-{mode}")
            run(["bash", "scripts/release.sh", version, "--publish"], missing, dict(missing_env, STUB_FIXTURES=mode), expected=1, contains="test-fixtures")
            assert_no_release(missing, missing_env, base / f"fixtures-{mode}/events")
            assert not (missing / "target/release-1.2.3/RECEIPT.json").exists()
        print("ok missing or incomplete test-fixtures refuse publication without a receipt")
        red, red_env = fixture(base / "red")
        run(["bash", "scripts/release.sh", version, "--publish"], red, dict(red_env, STUB_SEQUENCES="red"), expected=1, contains="sequence suites are red")
        assert_no_release(red, red_env, base / "red/events")
        assert not (red / "target/release-1.2.3/RECEIPT.json").exists()
        print("ok a red sequence lane refuses the tag without a receipt")
        absent, absent_env = fixture(base / "absent", manifest=False)
        run(["bash", "scripts/release.sh", version, "--publish"], absent, absent_env, expected=1, contains="sequence manifest missing")
        assert_no_release(absent, absent_env, base / "absent/events")
        assert not (absent / "target/release-1.2.3").exists(), "the stage was built before the manifest check"
        print("ok a missing manifest refuses the release before any build")

    def block_7():
        app_red, app_red_env = fixture(base / "app-red", touch=boundary)
        run(["bash", "scripts/release.sh", version, "--publish"], app_red, dict(app_red_env, STUB_CONSUMERS="red"), expected=1, contains="app suites are red")
        assert_no_release(app_red, app_red_env, base / "app-red/events")
        assert any(line.startswith("check_consumers ") for line in (base / "app-red/events").read_text().splitlines())
        assert not (app_red / "target/release-1.2.3/RECEIPT.json").exists()
        print("ok a red app suite refuses the tag after a lifecycle change")

    def block_8():
        forced, forced_env = fixture(base / "forced")
        run(["bash", "scripts/release.sh", version, "--publish"], forced, dict(forced_env, RELEASE_CONSUMERS="always", STUB_CONSUMERS="red"), expected=1, contains="app suites are red")
        assert_no_release(forced, forced_env, base / "forced/events")
        print("ok RELEASE_CONSUMERS=always runs the app suites without a boundary change")

    def block_9():
        waived, waived_env = fixture(base / "waived", touch=boundary)
        run(["bash", "scripts/release.sh", version, "--publish"], waived, dict(waived_env, CONSUMER_LANES="none", STUB_CONSUMERS="red"))
        receipt = json.loads((waived / "target/release-1.2.3/RECEIPT.json").read_text())
        assert receipt["consumers"] == "waived-by-owner" and receipt["consumer_lanes"] == {} and receipt["consumer_lanes_required"] == [], receipt
        assert not any(line.startswith("check_consumers ") for line in (base / "waived/events").read_text().splitlines()), "app suites ran although the owner waived them"
        print("ok CONSUMER_LANES=none tags without the app suites and records the waiver")

    def block_10():
        green, green_env = fixture(base / "green", touch=boundary)
        run(["bash", "scripts/release.sh", version, "--publish"], green, green_env)
        receipt = json.loads((green / "target/release-1.2.3/RECEIPT.json").read_text())
        assert receipt["consumers"] == "required" and receipt["consumer_lanes"] == {"ios": {"rc": "0"}, "android": {"rc": "0"}}, receipt
        green_events = (base / "green/events").read_text().splitlines()
        assert any(line.startswith("check_consumers ") and "--maven " in line and "--package-swift " in line for line in green_events), green_events
        assert subprocess.check_output([real_git, "-C", str(green), "cat-file", "-t", version], text=True).strip() == "commit"
        print("ok green sequences and app suites tag the release and record the receipt")

    def block_11():
        def report_case(case):
            kind, variable, mode, touch = case
            bad, bad_env = fixture(base / f"report-{kind}-{mode}", touch=touch)
            text = f"release receipt: {kind}.tsv is missing or empty" if mode == "missing-file" else "lane reports are missing or incomplete"
            run(["bash", "scripts/release.sh", version, "--publish"], bad, dict(bad_env, **{variable: mode}), expected=1, contains=text)
            assert_no_release(bad, bad_env, base / f"report-{kind}-{mode}/events")
            assert not (bad / "target/release-1.2.3/RECEIPT.json").exists()
            return f"ok {kind} report {mode} refuses the tag"

        for line in pool.map(report_case, (
            *(("sequences", "STUB_REPORT", mode, None) for mode in ("missing-file", "missing-lane", "partial", "zero", "rc")),
            *(("consumers", "STUB_CONSUMER_REPORT", mode, boundary) for mode in ("missing-file", "missing-lane", "rc")),
        )):
            print(line)


    def block_12():
        def identity_case(case):
            mode, variables, text = case
            bad, bad_env = fixture(base / f"identity-{mode}", touch=boundary)
            run(["bash", "scripts/release.sh", version, "--publish"], bad, dict(bad_env, **variables), expected=1, contains=text)
            assert_no_release(bad, bad_env, base / f"identity-{mode}/events", foreign=int(mode == "foreign-package-commit"))
            assert not (bad / "target/release-1.2.3/RECEIPT.json").exists()
            return f"ok {mode} refuses the receipt, the package commit and the tag"

        for line in pool.map(identity_case, (
            ("another-sha", {"STUB_SHA": "0" * 40}, "lane reports are missing or incomplete"),
            ("another-run", {"STUB_RUN": "another-run"}, "lane reports are missing or incomplete"),
            ("head-moved", {"STUB_MOVE_HEAD": "1"}, "source commit changed during the run"),
            ("foreign-package-commit", {"STUB_MOVE_HEAD": "1", "STUB_MOVE_SUBJECT": f"Package release {version}"}, "source commit changed during the run"),
        )):
            print(line)

    def block_13():
        dry, dry_env = fixture(base / "identity-foreign-package-commit-dry", touch=boundary)
        run(["bash", "scripts/release.sh", version], dry, dict(dry_env, STUB_MOVE_HEAD="1", STUB_MOVE_SUBJECT=f"Package release {version}"), expected=1, contains="source commit changed during the run")
        assert_no_release(dry, dry_env, base / "identity-foreign-package-commit-dry/events", foreign=1)
        assert not (dry / "target/release-1.2.3/RECEIPT.json").exists()
        print("ok foreign-package-commit refuses the receipt in the dry run")

    def block_14():
        late, late_env = fixture(base / "foreign-after-tag")
        run(["bash", "scripts/release.sh", version, "--publish"], late, dict(late_env, STUB_AFTER_TAG="1"), expected=1, contains="source commit changed during the run")
        tagged = subprocess.check_output([real_git, "-C", str(late), "rev-parse", version + "^{commit}"], text=True).strip()
        head = subprocess.check_output([real_git, "-C", str(late), "rev-parse", "HEAD"], text=True).strip()
        assert tagged != head, "the foreign commit did not land after the tag"
        late_events = (base / "foreign-after-tag/events").read_text().splitlines()
        assert not any(line.startswith("git push ") or line.startswith("gh ") for line in late_events), late_events
        assert not subprocess.check_output([real_git, "-C", str(late), "ls-files", "--", "swift/Sources/DBlayer/dblayer.swift"], text=True).strip()
        print("ok a foreign commit landing after the tag stops the release before the push")

    def block_15():
        own, own_env = fixture(base / "own-extra")
        own_head = subprocess.check_output([real_git, "-C", str(own), "rev-parse", "HEAD"], text=True).strip()
        own_manifest = (own / "Package.swift").read_bytes()
        run(["bash", "scripts/release.sh", version, "--publish"], own, dict(own_env, STUB_COMMIT_EXTRA="core/extra.rs"), expected=1, contains="must change")
        assert subprocess.check_output([real_git, "-C", str(own), "rev-parse", "HEAD"], text=True).strip() == own_head
        assert not subprocess.check_output([real_git, "-C", str(own), "diff", "--cached", "--name-only"], text=True).strip()
        assert (own / "Package.swift").read_bytes() == own_manifest
        assert not subprocess.check_output([real_git, "-C", str(own), "ls-files", "--", "swift/Sources/DBlayer/dblayer.swift"], text=True).strip()
        assert subprocess.check_output([real_git, "-C", str(own), "tag", "--list", version], text=True).strip() == ""
        assert not any(line.startswith("gh ") or line.startswith("git push ") for line in (base / "own-extra/events").read_text().splitlines())
        print("ok an extra package file refuses the tag without changing master or its index")

    def block_16():
        wrong, wrong_env = fixture(base / "own-wrong-parent")
        run(["bash", "scripts/release.sh", version, "--publish"], wrong, dict(wrong_env, STUB_REPARENT="1"), expected=1, contains="is not directly on source commit")
        assert subprocess.check_output([real_git, "-C", str(wrong), "tag", "--list", version], text=True).strip() == ""
        assert not any(line.startswith("gh ") or line.startswith("git push ") for line in (base / "own-wrong-parent/events").read_text().splitlines())
        print("ok the own package commit with a wrong parent refuses the tag")

    def block_17():
        locked, locked_env, lock = lock_fixture("locked")
        hang = base / "hang"
        subprocess.run(["mkfifo", str(hang)], check=True)
        holder = subprocess.Popen(["cat", str(hang)])
        try:
            (lock / "holder").write_text(f"{holder.pid} {version}\n")
            run(["bash", "scripts/release.sh", version], locked, locked_env, expected=1, contains=f"holder pid {holder.pid}, alive")
            assert (lock / "holder").read_text().startswith(str(holder.pid)), "the second run removed the lock of a live holder"
            assert not (locked / "target/release-1.2.3").exists()
        finally:
            holder.kill()
            holder.wait()
        run(["bash", "scripts/release.sh", version], locked, locked_env, expected=1, contains=f"holder pid {holder.pid}, dead")
        assert (lock / "holder").read_text().startswith(str(holder.pid)), "the lock of a dead holder was replaced"
        assert not (locked / "target/release-1.2.3").exists()
        unwritten, unwritten_env, unwritten_lock = lock_fixture("lock-no-holder")
        run(["bash", "scripts/release.sh", version], unwritten, unwritten_env, expected=1, contains="holder pid none, unknown")
        assert unwritten_lock.is_dir(), "the lock without a holder was replaced"
        assert str(unwritten_lock) in run(["bash", "scripts/release.sh", version], unwritten, unwritten_env, expected=1).stderr
        shutil.rmtree(lock)
        run(["bash", "scripts/release.sh", version], locked, locked_env, contains="Package.swift to be written:")
        assert not lock.exists(), "the lock stayed after the run ended"
        print("ok an existing lock refuses the run, is never replaced, and a finished run releases it")

    def block_18():
        def signal_case(sig):
            sig_repo, sig_env = fixture(base / f"signal-{sig.name}")
            (sig_repo / "scripts/check_docs.sh").write_text("#!/bin/sh\n[ -e \"$TEST_ROOT/target/arm\" ] || exit 0\necho started\nread name < \"$TEST_ROOT/target/go\"\nkill -s \"$name\" $$\n")
            subprocess.run([real_git, "-C", str(sig_repo), "commit", "-aq", "--amend", "--no-edit"], check=True, capture_output=True)
            (sig_repo / "target").mkdir(exist_ok=True)
            (sig_repo / "target/arm").touch()
            os.mkfifo(sig_repo / "target/go")
            proc = subprocess.Popen(["bash", "scripts/release.sh", version], cwd=sig_repo, env=sig_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            watchdog = threading.Timer(30, proc.kill)
            watchdog.start()
            started = any(line.strip() == "started" for line in proc.stdout)
            assert started, f"the release run did not reach its first check: {proc.wait()} {proc.stderr.read()}"
            assert (sig_repo / "target/release.lock").is_dir()
            proc.send_signal(sig)
            (sig_repo / "target/go").write_text(sig.name[3:])
            code = proc.wait(timeout=60)
            watchdog.cancel()
            assert code == 128 + sig.value, f"{sig.name}: release.sh exited {code}: {proc.stderr.read()}"
            assert not (sig_repo / "target/release.lock").exists(), f"the lock stayed after {sig.name}"
            (sig_repo / "target/arm").unlink()
            run(["bash", "scripts/release.sh", version], sig_repo, sig_env, contains="Package.swift to be written:")
            return f"ok {sig.name} releases the lock"

        for line in pool.map(signal_case, (signal.SIGHUP, signal.SIGINT, signal.SIGTERM)):
            print(line)

    def block_19():
        dry, dry_env = fixture(base / "report-dry")
        run(["bash", "scripts/release.sh", version], dry, dict(dry_env, STUB_REPORT="partial"), expected=1, contains="lane reports are missing or incomplete")
        assert not (dry / "target/release-1.2.3/RECEIPT.json").exists()
        print("ok the dry run refuses an incomplete report")

    def block_20():
        sequences_script = release_script.parent / "check_sequences.sh"

        def swift_lane(name, results, missing=None):
            root = base / name
            for script in ("check_sequences.sh", "check_bounded.sh", "check_steps.sh", "check_artifact_provenance.sh"):
                (root / "scripts").mkdir(parents=True, exist_ok=True)
                shutil.copy2(release_script.parent / script, root / "scripts" / script)
            (root / "core/src/ffi/selftest").mkdir(parents=True)
            (root / "core/src/ffi/selftest/manifest.tsv").write_text("version\t1\nid\taliases\tlane\ttest\tstate\ts1\tprovenance\n" + "".join(f"{n}\t\tswift\tSuite.{n}\tx\tx\tx\n" for n, _ in results))
            (root / "swift/Sources/DBlayer").mkdir(parents=True)
            (root / "swift/Sources/DBlayer/dblayer.swift").write_text("bindings")
            (root / "swift/DBlayerFFI.xcframework").mkdir()
            (root / "swift/DBlayerFFI.xcframework/Info.plist").write_text("info")
            for path, text in (("src/main/kotlin/com/noma4i/dblayer/dblayer.kt", "kt"), *((f"src/main/jniLibs/{abi}/libdblayer.so", abi) for abi in ("arm64-v8a", "armeabi-v7a", "x86_64", "x86"))):
                (root / "kotlin" / path).parent.mkdir(parents=True, exist_ok=True)
                (root / "kotlin" / path).write_text(text)
            stage = root / "stage"
            stage.mkdir()
            with zipfile.ZipFile(stage / "DBlayer.xcframework.zip", "w") as archive:
                for slice_name in (name for name in slices if name != missing):
                    archive.writestr(f"DBlayer.xcframework/{slice_name}/DBlayer.framework/DBlayer", "binary")
            with zipfile.ZipFile(stage / "dblayer-android.zip", "w") as archive:
                archive.writestr("src/main/kotlin/com/noma4i/dblayer/dblayer.kt", "kt")
                for abi in ("arm64-v8a", "armeabi-v7a", "x86_64", "x86"):
                    archive.writestr(f"src/main/jniLibs/{abi}/libdblayer.so", abi)
            (stage / "dblayer-gen-macos-universal").write_text("generator")
            (stage / "SHA256SUMS").write_text("".join(f"{hashlib.sha256((stage / n).read_bytes()).hexdigest()}  {n}\n" for n in attachments))
            (stage / "APPLE_INPUTS").write_text(run(["bash", "scripts/check_artifact_provenance.sh", "--apple-inputs"], root, dict(os.environ)).stdout)
            bin_dir = root / "bin"
            bin_dir.mkdir()
            failure = '<failure message="x"/>'
            cases = "".join(f'<testcase classname="DBlayerTests.Suite" name="{n}()">{"" if good else failure}</testcase>' for n, good in results)
            swift = bin_dir / "swift"
            swift.write_text(f"""#!/bin/sh
    out=""
    while [ "$#" -gt 0 ]; do [ "$1" = --xunit-output ] && out="$2"; shift; done
    printf '<testsuites><testsuite name="s">{cases}</testsuite></testsuites>' > "${{out%.xml}}-swift-testing.xml"
    echo 'Test run passed'
    """)
            swift.chmod(0o755)
            env = dict(os.environ, PATH=f"{bin_dir}:{os.environ['PATH']}", BUILD_SLOT=str(root / "none"))
            return root, stage, env

        root, stage, env = swift_lane("swift-green", [("a", True), ("b", True)])
        run(["bash", "scripts/check_sequences.sh", str(stage), "--lane", "swift"], root, env, contains="")
        assert (stage / "sequences.tsv").read_text().split("\t")[:3] == ["swift", "2", "2"], (stage / "sequences.tsv").read_text()
        root, stage, env = swift_lane("swift-red", [("a", True), ("b", False)])
        run(["bash", "scripts/check_sequences.sh", str(stage), "--lane", "swift"], root, env, expected=1, contains="1 of 2 listed tests passed")
        print("ok the Swift lane counts passed tests from the xunit report and fails a failed one")
        root, stage, env = swift_lane("swift-tree-changed", [("a", True)])
        (root / binding_path).write_text("changed bindings")
        run(["bash", "scripts/check_sequences.sh", str(stage), "--lane", "swift"], root, env, expected=1, contains="staged Swift binary was built from another tree")
        root, stage, env = swift_lane("swift-tampered", [("a", True)])
        with zipfile.ZipFile(stage / "DBlayer.xcframework.zip", "a") as archive:
            archive.writestr("DBlayer.xcframework/extra", "tampered")
        run(["bash", "scripts/check_sequences.sh", str(stage), "--lane", "swift"], root, env, expected=1, contains="differ from SHA256SUMS")
        print("ok the sequence lanes refuse a tampered asset and a binary of another tree")
        for missing in tvos_slices:
            root, stage, env = swift_lane(f"swift-without-{missing}", [("a", True)], missing)
            run(["bash", "scripts/check_sequences.sh", str(stage), "--lane", "swift"], root, env, expected=1, contains=f"staged XCFramework lacks {missing}\n")
        print("ok the sequence lanes refuse a staged binary without a tvOS slice")

    def block_21():
        root = base / "consumers"
        for name in ("stage", "maven", "repo"):
            (root / name).mkdir(parents=True)
        with zipfile.ZipFile(root / "stage/DBlayer.xcframework.zip", "w") as archive:
            archive.writestr("DBlayer.xcframework/Info.plist", "info")
        for name in ("dblayer-android.zip", "dblayer-gen-macos-universal"):
            (root / "stage" / name).write_text("x")
        (root / "stage/SHA256SUMS").write_text("".join(f"{hashlib.sha256((root / 'stage' / n).read_bytes()).hexdigest()}  {n}\n" for n in attachments))
        for suffix in ("aar", "pom", "module"):
            (root / f"maven/dblayer-{version}.{suffix}").write_text("x")
        manifest = root / "Package.swift"
        manifest.write_text(f'.binaryTarget(\n  name: "DBlayer",\n  url: "https://example.test/{version}/DBlayer.xcframework.zip",\n  checksum: "abc"\n),\n')
        git_env = dict(os.environ, GIT_AUTHOR_NAME="n", GIT_AUTHOR_EMAIL="n@n", GIT_COMMITTER_NAME="n", GIT_COMMITTER_EMAIL="n@n")
        run([real_git, "init", "-q", "-b", "master", str(root / "repo")], root, git_env)
        run([real_git, "-C", str(root / "repo"), "commit", "-q", "--allow-empty", "-m", "i"], root, git_env)
        check = 'test -d "$DBLAYER_PACKAGE/DBlayer.xcframework" && grep -q \'path: "DBlayer.xcframework"\' "$DBLAYER_PACKAGE/Package.swift"'
        check += ' && test -f "$DBLAYER_PACKAGE/bindgen/Cargo.toml"'
        check += ' && test -d "$DBLAYER_PACKAGE/swift/Sources/DBlayerTesting" && test ! -e "$DBLAYER_PACKAGE/swift/Sources/DBlayer"'
        env = dict(os.environ, CONSUMER_REPO=str(root / "repo"), CONSUMER_IOS_COMMAND=check, CONSUMER_WORK_ROOT=str(root), BUILD_SLOT=str(root / "none"))
        run(["bash", str(source / "scripts/check_consumers.sh"), str(root / "stage"), "--version", version, "--maven", str(root / "maven"), "--package-swift", str(manifest), "--lane", "ios"], root, env, contains="lane ios green")
        print("ok the app lanes get an XCFramework named after the binary target")
        (root / "stage/DBlayer.xcframework.zip").write_bytes(b"tampered")
        run(["bash", str(source / "scripts/check_consumers.sh"), str(root / "stage"), "--version", version, "--maven", str(root / "maven"), "--package-swift", str(manifest), "--lane", "ios"], root, env, expected=1, contains="differ from SHA256SUMS")
        print("ok the app lanes refuse a tampered asset")

    def block_25():
        def refused(repo, env, events_file, text):
            run(["bash", "scripts/release.sh", version, "--publish"], repo, env, expected=1, contains=text)
            events = events_file.read_text().splitlines()
            assert not any(line.startswith("gh ") or line.startswith("git push ") for line in events), events

        raw, raw_env = fixture(base / "raw-swift")
        refused(raw, dict(raw_env, STUB_RAW_SWIFT="1"), base / "raw-swift/events", "raw Swift")
        assert_no_release(raw, raw_env, base / "raw-swift/events")
        for missing in tvos_slices:
            repo, env = fixture(base / f"without-{missing}")
            events_file = base / f"without-{missing}/events"
            refused(repo, dict(env, STUB_MISSING_SLICE=missing), events_file, f"/{missing}/DBlayer.framework/DBlayer")
            assert_no_release(repo, env, events_file)
        print("ok a built binary without a tvOS slice refuses publication")
        tampered, tampered_env = fixture(base / "tampered-asset")
        run(["bash", "scripts/release.sh", version], tampered, tampered_env)
        stage = tampered / "target/release-1.2.3"
        sums = (stage / "SHA256SUMS").read_text()
        (stage / "SHA256SUMS").write_text("".join(sums.splitlines(True)[1:]))
        refused(tampered, tampered_env, base / "tampered-asset/events", "SHA256SUMS does not cover")
        (stage / "SHA256SUMS").write_text(sums)
        with open(stage / "DBlayer.xcframework.zip", "ab") as handle:
            handle.write(b"tampered")
        refused(tampered, tampered_env, base / "tampered-asset/events", "FAILED")
        assert_no_release(tampered, tampered_env, base / "tampered-asset/events")
        old, old_env = fixture(base / "binding-tag")
        def out(*args, **kwargs):
            return subprocess.check_output([real_git, "-C", str(old), *args], text=True, **kwargs).strip()
        index = dict(os.environ, GIT_INDEX_FILE=str(base / "binding-tag/index"))
        out("read-tree", "HEAD", env=index)
        out("update-index", "--add", "--cacheinfo", f"100644,{out('hash-object', '-w', binding_path)},{binding_path}", env=index)
        package = out("commit-tree", out("write-tree", env=index), "-p", "HEAD", "-m", f"Package release {version}")
        out("tag", version, package)
        refused(old, old_env, base / "binding-tag/events", "carries the generated Swift binding")
        print("ok raw Swift, a tampered stage and a tag with the binding refuse publication")

    def reuse_fixture(name):
        repo, env = fixture(base / name, touch=boundary)
        env.update(CONSUMER_REPO=str(repo), CONSUMER_IOS_REF="master", CONSUMER_ANDROID_REF="master", CONSUMER_IOS_COMMAND="echo ios", CONSUMER_ANDROID_COMMAND="echo android")
        for lane in ("IOS", "ANDROID"):
            external = base / name / f"{lane}.input"
            external.write_text("candidate")
            env[f"CONSUMER_INPUTS_{lane}"] = str(external)
        return repo, env

    def block_22():
        repo, env = reuse_fixture("reuse-green")
        run(["bash", "scripts/release.sh", version], repo, env)
        events = base / "reuse-green/events"
        checks = lambda: [line for line in events.read_text().splitlines() if line.startswith(("check_sequences ", "check_consumers "))]
        green_checks = checks()
        assert len(green_checks) == 2, green_checks
        run(["bash", "scripts/release.sh", version, "--publish"], repo, env)
        assert checks() == green_checks, "unchanged inputs repeated successful checks"
        print("ok publish reuses successful checks with unchanged inputs")

    def block_23():
        repo, env = reuse_fixture("reuse-corrupt")
        run(["bash", "scripts/release.sh", version], repo, env)
        (repo / "target/release-1.2.3/RECEIPT.json").write_text("{")
        events = base / "reuse-corrupt/events"
        before = [line for line in events.read_text().splitlines() if line.startswith(("check_sequences ", "check_consumers "))]
        run(["bash", "scripts/release.sh", version, "--publish"], repo, env, expected=1, contains="receipt")
        assert [line for line in events.read_text().splitlines() if line.startswith(("check_sequences ", "check_consumers "))] == before
        assert_no_release(repo, env, events)
        print("ok corrupt receipts refuse publication without repeating checks")

    def block_24():
        repo, env = reuse_fixture("reuse-ios-change")
        run(["bash", "scripts/release.sh", version], repo, env)
        events = base / "reuse-ios-change/events"
        before = len(events.read_text().splitlines())
        Path(env["CONSUMER_INPUTS_IOS"]).write_text("changed candidate")
        run(["bash", "scripts/release.sh", version, "--publish"], repo, env)
        checks = [line for line in events.read_text().splitlines()[before:] if line.startswith(("check_sequences ", "check_consumers "))]
        assert len(checks) == 1 and checks[0].startswith("check_consumers ") and "--lane ios" in checks[0] and "--lane android" not in checks[0], checks
        print("ok changed iOS inputs run only the iOS consumer check")

    available = (block_1, block_2, block_3, block_4, block_5, block_6, block_7, block_8, block_9, block_10, block_11, block_12, block_13, block_14, block_15, block_16, block_17, block_18, block_19, block_20, block_21, block_22, block_23, block_24, block_25)
    selected = set(sys.argv[2:])
    assert selected <= {block.__name__ for block in available}, selected
    with ThreadPoolExecutor(max_workers=6) as blocks:
        futures = [blocks.submit(block) for block in available if not selected or block.__name__ in selected]
        for future in futures:
            future.result()
PY
