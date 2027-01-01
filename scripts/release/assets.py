"""Package and verify Entorhinal's installer assets on the release runners."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from zipfile import ZIP_DEFLATED, BadZipFile, ZipFile


BINARY = "ck-entorhinal"
MACOS_APP = "CortexKit.app"
TARGETS = ("darwin-arm64", "darwin-x64", "linux-x64", "linux-arm64", "windows-x64", "windows-arm64")
NOTICES_NAME = "THIRD-PARTY-NOTICES.md"
MACOS_APP_FILES = frozenset({
    f"{MACOS_APP}/Contents/Info.plist",
    f"{MACOS_APP}/Contents/MacOS/{BINARY}",
    f"{MACOS_APP}/Contents/Resources/CortexKit.icns",
    f"{MACOS_APP}/Contents/Resources/{NOTICES_NAME}",
    f"{MACOS_APP}/Contents/_CodeSignature/CodeResources",
    f"{MACOS_APP}/Contents/CodeResources",
})
MACOS_APP_REQUIRED = MACOS_APP_FILES - {f"{MACOS_APP}/Contents/CodeResources"}
MODULE_PAGE_NAME = "module-entorhinal.md"
MODULE_PAGE_SOURCE = Path("docs/module/entorhinal.md")
MANIFEST_NAME = "release-manifest.json"
# Declared in release-manifest.json so `ck restore` runs `ck-entorhinal restore`
# while the module is stopped for a last-computer restore (with a backup copy
# handed in) and while it is running for a joined-fleet restore.
RESTORE_DECLARATION = {
    "how": "command",
    "how_joined": "command",
    # A backup of another group is refused here; nothing may be downloaded for or
    # placed in another module before that answer.
    "check_first": True,
    "copies": True,
}
# Every file `assemble` writes, and so every file a release publishes.
RELEASE_FILES = frozenset(
    [f"{BINARY}-{target}.zip{suffix}" for target in TARGETS for suffix in ("", ".sha256")]
    + [MODULE_PAGE_NAME, f"{MODULE_PAGE_NAME}.sha256", MANIFEST_NAME]
)
# The two settings that name a finished candidate run to publish. A release tag's
# message carries them as `key=value` lines; a manual run takes them as inputs.
CANDIDATE_FORMATS = {
    "candidate_run_id": (r"[1-9][0-9]*", "a workflow run id without leading zeros"),
    "candidate_checksums_sha256": (r"[0-9a-f]{64}", "64 lowercase hex digits"),
}
TRIPLET = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
GLIBC_FLOOR = (2, 28)
# The registry database, relative to Entorhinal's data folder. It is the only
# SQLite file whose contents can't be rebuilt, so it is the only one declared.
STORE_NAME = "store.db"
MIGRATIONS_SOURCE = Path(__file__).resolve().parents[2] / "crates/entorhinal-core/src/lib.rs"
MAX_STORE_VERSION = 2147483647


def archive_path(directory, target):
    return directory / f"{BINARY}-{target}.zip"


def member_name(target):
    return f"{BINARY}.exe" if target.startswith("windows-") else BINARY


def pack(args):
    name = member_name(args.target)
    # Check both files first, so that a refusal leaves no half-written ZIP behind.
    for path in (args.source / name, args.notices):
        if not path.is_file() or not path.stat().st_size:
            raise ValueError(f"{path}: missing or empty; the ZIP needs both {name} and {NOTICES_NAME}")
    args.directory.mkdir(parents=True, exist_ok=True)
    # The other CLI faces are placement links, not files in the archive.
    with ZipFile(archive_path(args.directory, args.target), "x", ZIP_DEFLATED) as archive:
        archive.write(args.source / name, arcname=name)
        archive.write(args.notices, arcname=NOTICES_NAME)


def checksum(archive):
    digest = hashlib.sha256()
    with archive.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return f"{digest.hexdigest()}  {archive.name}\n".encode("ascii")


def archive_member(archive, target):
    entries = archive.infolist()
    if target.startswith("darwin-"):
        files = {}
        for entry in entries:
            name = entry.filename
            if name.endswith("/"):
                if not name.startswith(f"{MACOS_APP}/"):
                    raise ValueError(f"{archive.filename}: unexpected directory {name}")
                continue
            if name not in MACOS_APP_FILES or not entry.file_size:
                raise ValueError(
                    f"{archive.filename}: unexpected or empty entry {name}; expected only {MACOS_APP} app files"
                )
            if name in files:
                raise ValueError(f"{archive.filename}: duplicate entry {name}")
            files[name] = entry
        missing = sorted(MACOS_APP_REQUIRED - files.keys())
        if missing:
            raise ValueError(f"{archive.filename}: missing required app files: {', '.join(missing)}")
        program = files[f"{MACOS_APP}/Contents/MacOS/{BINARY}"]
        mode = program.external_attr >> 16
        if not stat.S_ISREG(mode) or not mode & stat.S_IXUSR:
            raise ValueError(f"{archive.filename}: {program.filename} must be a regular executable")
        return program

    expected = member_name(target)
    if ([entry.filename for entry in entries] != [expected, NOTICES_NAME]
            or not all(entry.file_size for entry in entries)):
        raise ValueError(f"{archive.filename}: expected only a nonempty {expected} and {NOTICES_NAME} at the ZIP root")
    if not target.startswith("windows-"):
        mode = entries[0].external_attr >> 16
        if not stat.S_ISREG(mode) or not mode & stat.S_IXUSR:
            raise ValueError(f"{archive.filename}: {expected} must be a regular executable")
    return entries[0]


def probe(path, flag):
    return subprocess.check_output([str(path), flag], text=True, timeout=15).strip()


def check_glibc(args):
    floor = ".".join(map(str, GLIBC_FLOOR))
    incompatible = []
    for binary in args.binaries:
        version_info = subprocess.check_output(
            ["readelf", "--wide", "--version-info", "--", str(binary)],
            env=dict(os.environ, LC_ALL="C"), text=True,
        )
        # In readelf's version needs entries, Name precedes Flags. Version
        # definitions are exports, not requirements, and have Flags first.
        versions = re.findall(r"^\s*0x[0-9a-f]+:\s+Name: GLIBC_([0-9]+(?:\.[0-9]+)+)\s+Flags:", version_info, re.M)
        required = max((tuple(map(int, version.split("."))) for version in versions), default=None)
        if required is None:
            print(f"{binary}: no GLIBC version requirements")
            continue
        version = ".".join(map(str, required))
        print(f"{binary}: requires GLIBC_{version} (limit GLIBC_{floor})")
        if required > GLIBC_FLOOR:
            incompatible.append(str(binary))
    if incompatible:
        raise ValueError(f"glibc requirement exceeds GLIBC_{floor}: {', '.join(incompatible)}")


# Build-machine prefixes that must never appear in a shipped binary, lowercased
# for case-insensitive comparison (Windows paths are not case-sensitive).
BUILD_PATH_LITERALS = (
    ("/Users/", b"/users/"),
    ("/home/runner/", b"/home/runner/"),
    ("C:\\Users\\", b"c:\\users\\"),
    ("C:/Users/", b"c:/users/"),
    ("C:\\\\Users\\\\", b"c:\\\\users\\\\"),
    ("AWS-LC~", b"aws-lc~"),
)
# Environment variables whose values name folders on the release runner.
BUILD_PATH_ENV_VARS = ("RUNNER_TEMP", "GITHUB_WORKSPACE", "CARGO_HOME", "HOME", "USERPROFILE")


def find_build_path_leaks(content, environ=None):
    """Return descriptions of build-machine paths found in a binary's bytes."""
    environ = os.environ if environ is None else environ
    lowered = content.lower()
    needles = [(label, needle) for label, needle in BUILD_PATH_LITERALS]
    for name in BUILD_PATH_ENV_VARS:
        value = (environ.get(name) or "").strip().rstrip("/\\")
        # Skip empty values and bare roots such as "/" or "C:\\", which match nothing specific.
        if len(value) < 4 or not (value.startswith("/") or re.match(r"^[A-Za-z]:[\\/]", value)):
            continue
        variants = {value, value.replace("\\", "/")}
        if re.match(r"^[A-Za-z]:", value):
            variants.add(value.replace("/", "\\"))
        for variant in sorted(variants):
            needles.append((f"{name} ({variant})", variant.lower().encode("utf-8", "surrogateescape")))

    leaks = []
    for label, needle in needles:
        if not needle:
            continue
        first = lowered.find(needle)
        if first < 0:
            continue
        count = lowered.count(needle)
        snippet = content[first:first + 100].split(b"\x00", 1)[0]
        leaks.append(f"{label} ({count}x, first at byte {first}: {snippet!r})")
    return leaks


def check_binary(executable, version, revision, *, label=None):
    validate_revision(revision)
    label = label or executable
    executable = executable.resolve(strict=True)
    reported = probe(executable, "--version")
    if reported != f"{BINARY} {version}":
        raise ValueError(f"{label}: unexpected --version: {reported!r}, expected {BINARY} {version}")
    manifest = json.loads(probe(executable, "--manifest"))
    if (manifest["module_id"] != "entorhinal" or manifest["module_version"] != version
            or manifest["registration_channel"] is not True):
        raise ValueError(f"{label}: --manifest must declare entorhinal {version} with registration_channel true")
    # Entorhinal's --version reports only the crate version. Release builds
    # stamp the Git SHA in --manifest, and only for a clean tree.
    stamped = manifest.get("provenance", {}).get("build_git_sha")
    if stamped != revision:
        raise ValueError(f"{label}: --manifest provenance reports {stamped!r}, expected {revision}")
    leaks = find_build_path_leaks(executable.read_bytes())
    if leaks:
        raise ValueError(f"{label}: binary leaks build-machine paths: {'; '.join(leaks)}")
    print(f"{label}: {reported} (manifest commit {stamped}, no build paths)")


def verify_target(args):
    path = archive_path(args.directory, args.target)
    with tempfile.TemporaryDirectory() as scratch, ZipFile(path) as archive:
        member = archive_member(archive, args.target)
        if args.target.startswith("darwin-"):
            # macOS kills an app-packaged binary copied out of its .app bundle,
            # so extract the complete CortexKit.app before probing the program.
            for entry in archive.infolist():
                if entry.filename.endswith("/"):
                    continue
                target_path = Path(scratch) / entry.filename
                target_path.parent.mkdir(parents=True, exist_ok=True)
                with archive.open(entry) as source, target_path.open("xb") as destination:
                    shutil.copyfileobj(source, destination)
                mode = entry.external_attr >> 16
                target_path.chmod(0o755 if mode & stat.S_IXUSR else 0o644)
            executable = Path(scratch) / member.filename
        else:
            executable = Path(scratch) / member.filename
            with archive.open(member) as source, executable.open("xb") as destination:
                shutil.copyfileobj(source, destination)
            executable.chmod(0o755)
        if args.target.startswith("windows-"):
            # The build runner has the Visual C++ runtime installed, so running
            # the binary there can't show that it is missing one.
            checker = Path(__file__).with_name("check_windows_imports.py")
            subprocess.run([sys.executable, str(checker), str(executable)], check=True)
        check_binary(executable, args.version, args.revision, label=path)
    path.with_suffix(".zip.sha256").write_bytes(checksum(path))


def validate_revision(revision):
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("expected a full 40-character Git commit SHA")


def core_floor(dry_run):
    floor = os.environ.get("ENTORHINAL_REQUIRES_CORE", "")
    if not floor and dry_run:
        return None
    if not re.fullmatch(TRIPLET, floor):
        raise ValueError("ENTORHINAL_REQUIRES_CORE must be set to the confirmed MAJOR.MINOR.PATCH floor before publishing")
    return floor


def store_versions(source=MIGRATIONS_SOURCE):
    """Read the minimum format number each declared store requires from Rust source.

    Matches `MarkedChain::needed()` over `MIGRATIONS` and `HARMLESS_MIGRATIONS`.
    The assemble job has no Rust build to ask, and a number written here would go
    stale with the next migration.
    """
    text = Path(source).read_text(encoding="utf-8")
    tables = re.findall(r"^const MIGRATIONS: \[Migration; ([0-9]+)\] = \[\n(.*?)^\];", text, re.M | re.S)
    if len(tables) != 1:
        raise ValueError(f"{source}: expected one MIGRATIONS table; found {len(tables)}")
    count, body = tables[0]
    versions = [int(version) for version in re.findall(r"^\s*version: ([0-9]+),$", body, re.M)]
    # A version this pattern can't read would otherwise publish an older number.
    if len(versions) != int(count) or versions != sorted(set(versions)):
        raise ValueError(f"{source}: expected {count} MIGRATIONS versions in rising order; read {len(versions)}")
    if not versions or not 1 <= versions[0] <= versions[-1] <= MAX_STORE_VERSION:
        raise ValueError(f"{source}: {STORE_NAME} needs a version from 1 to {MAX_STORE_VERSION}")
    harmless_tables = re.findall(
        r"^const HARMLESS_MIGRATIONS: &\[HarmlessStep\] = &\[(?:\];|\n(.*?)^\];)", text, re.M | re.S
    )
    if len(harmless_tables) != 1:
        raise ValueError(f"{source}: expected one HARMLESS_MIGRATIONS table; found {len(harmless_tables)}")
    harmless_body = harmless_tables[0]
    harmless_entries = re.findall(r"\bHarmlessStep\s*\{", harmless_body)
    harmless_versions = [int(version) for version in re.findall(r"^\s*version: ([0-9]+),$", harmless_body, re.M)]
    if len(harmless_versions) != len(harmless_entries) or len(harmless_versions) != len(set(harmless_versions)):
        raise ValueError(f"{source}: malformed or duplicate HARMLESS_MIGRATIONS versions")
    version_set = set(versions)
    unknown = sorted(set(harmless_versions) - version_set)
    if unknown:
        raise ValueError(f"{source}: HARMLESS_MIGRATIONS names unknown version(s): {unknown}")
    required = [version for version in versions if version not in set(harmless_versions)]
    if not required:
        raise ValueError(f"{source}: {STORE_NAME} needs at least one required migration")
    return {STORE_NAME: required[-1]}


def page_source(args):
    page = getattr(args, "page", None)
    if page is None:
        page = MODULE_PAGE_SOURCE
    return Path(page)


def read_page(args):
    source = page_source(args)
    if not source.is_file():
        raise ValueError(f"{source}: docs/module/entorhinal.md is missing; the release must publish {MODULE_PAGE_NAME}")
    return source.read_bytes()


def require_inventory(directory, files):
    actual = {path.name for path in directory.iterdir()}
    if actual != files:
        raise ValueError(f"wrong asset inventory: missing {sorted(files - actual)}; unexpected {sorted(actual - files)}")


def verify_archive(path, target):
    sidecar = path.with_suffix(".zip.sha256")
    if sidecar.read_bytes() != checksum(path):
        raise ValueError(f"{sidecar}: checksum does not match the ZIP")
    with ZipFile(path) as archive:
        archive_member(archive, target)
        if archive.testzip() is not None:
            raise ValueError(f"{path}: ZIP integrity check failed")


def release_manifest(version, stores, floor):
    # ck setup looks for reports in --version, not in --manifest.
    manifest: dict[str, object] = {
        "binaries": {BINARY: {"reports": version}},
        "stores": stores,
        "restore": dict(RESTORE_DECLARATION),
    }
    if floor is not None:
        manifest["requires_core"] = floor
    return manifest


def candidate_digest(directory: Path) -> str:
    """Return one SHA-256 that covers the name and bytes of every release file.

    It equals `sha256sum` over the folder's files in name order, hashed again.
    """
    require_inventory(directory, RELEASE_FILES)
    digest = hashlib.sha256()
    for name in sorted(RELEASE_FILES):
        path = directory / name
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"{path}: expected a regular file")
        digest.update(checksum(path))
    return digest.hexdigest()


def parse_candidate_spec(text: str) -> tuple[str | None, str | None]:
    """Read the candidate run id and digest from a tag message or manual inputs.

    Any line that starts with neither key is prose. A line that does start with
    one must be exact, so a typo stops the release instead of starting a rebuild.
    """
    found: dict[str, str] = {}
    for line in re.split(r"\r?\n", text):
        key, separator, value = line.partition("=")
        if not separator or key not in CANDIDATE_FORMATS:
            continue
        pattern, description = CANDIDATE_FORMATS[key]
        if key in found:
            raise ValueError(f"{key} is set more than once")
        if not re.fullmatch(pattern, value):
            raise ValueError(f"{key} must be {description}; found {value!r}")
        found[key] = value
    missing = [key for key in CANDIDATE_FORMATS if key not in found]
    if found and missing:
        raise ValueError(f"{', '.join(found)} is set without {', '.join(missing)}; set both or neither")
    return found.get("candidate_run_id"), found.get("candidate_checksums_sha256")


def parse_candidate_tag():
    # Only the two ASCII lines matter, so prose in another encoding is harmless.
    text = sys.stdin.buffer.read().decode("utf-8", "replace")
    run_id, digest = parse_candidate_spec(text)
    print(f"candidate_run_id={run_id or ''}\ncandidate_checksums_sha256={digest or ''}")


def verify_candidate(args):
    """Copy a finished candidate's release files, after checking them against this commit."""
    pattern, description = CANDIDATE_FORMATS["candidate_checksums_sha256"]
    if not re.fullmatch(pattern, args.expected_digest):
        raise ValueError(f"--expected-digest must be {description}; found {args.expected_digest!r}")
    digest = candidate_digest(args.directory)
    if digest != args.expected_digest:
        raise ValueError(f"{args.directory}: candidate digest is {digest}, expected {args.expected_digest}")
    for target in TARGETS:
        verify_archive(archive_path(args.directory, target), target)

    page = args.directory / MODULE_PAGE_NAME
    if page.read_bytes() != read_page(args):
        raise ValueError(f"{page}: does not match {page_source(args)} in this checkout")
    sidecar = args.directory / f"{MODULE_PAGE_NAME}.sha256"
    if sidecar.read_bytes() != checksum(page):
        raise ValueError(f"{sidecar}: checksum does not match the module page")

    manifest = args.directory / MANIFEST_NAME
    expected = release_manifest(args.version, store_versions(), core_floor(args.dry_run))
    actual = json.loads(manifest.read_text(encoding="utf-8"))
    if actual != expected:
        raise ValueError(f"{manifest}: declares {json.dumps(actual)}, expected {json.dumps(expected)}")

    args.output.mkdir(parents=True)
    for name in sorted(RELEASE_FILES):
        shutil.copyfile(args.directory / name, args.output / name)
    if candidate_digest(args.output) != args.expected_digest:
        raise ValueError(f"{args.output}: the copied files do not match the candidate")
    print(f"Verified candidate {digest}; copied {len(RELEASE_FILES)} files to {args.output}")


def assemble(args):
    floor = core_floor(args.dry_run)
    page_bytes = read_page(args)
    stores = store_versions()
    archives = [archive_path(args.directory, target) for target in TARGETS]
    files = {path.name for path in archives} | {f"{path.name}.sha256" for path in archives}
    require_inventory(args.directory, files)
    args.output.mkdir(parents=True)
    for target in TARGETS:
        path = archive_path(args.directory, target)
        sidecar = path.with_suffix(".zip.sha256")
        verify_archive(path, target)
        shutil.copyfile(path, args.output / path.name)
        shutil.copyfile(sidecar, args.output / sidecar.name)

    # The documentation site renders the module page from the release asset,
    # so stage a byte copy of the tagged commit's page with a matching sidecar.
    page_output = args.output / MODULE_PAGE_NAME
    page_output.write_bytes(page_bytes)
    (page_output.parent / f"{page_output.name}.sha256").write_bytes(checksum(page_output))

    manifest = release_manifest(args.version, stores, floor)
    (args.output / MANIFEST_NAME).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(f"Verified {len(archives)} ZIPs and sidecars; prepared {len(list(args.output.iterdir()))} files in {args.output}")
    # A later release names this digest to publish these files without rebuilding.
    print(f"candidate_checksums_sha256: {candidate_digest(args.output)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    packaging = commands.add_parser("pack")
    packaging.add_argument("source", type=Path)
    packaging.add_argument("directory", type=Path)
    packaging.add_argument("target", choices=TARGETS)
    packaging.add_argument("--notices", type=Path, required=True,
                           help=f"license texts stored as {NOTICES_NAME}")
    binary_check = commands.add_parser("check-binary")
    binary_check.add_argument("executable", type=Path)
    binary_check.add_argument("version")
    binary_check.add_argument("revision")
    glibc_check = commands.add_parser("check-glibc")
    glibc_check.add_argument("binaries", type=Path, nargs="+")
    verification = commands.add_parser("verify-target")
    verification.add_argument("directory", type=Path)
    verification.add_argument("target", choices=TARGETS)
    verification.add_argument("version")
    verification.add_argument("revision")
    assembly = commands.add_parser("assemble")
    assembly.add_argument("directory", type=Path)
    assembly.add_argument("output", type=Path)
    assembly.add_argument("version")
    assembly.add_argument("--page", type=Path, default=MODULE_PAGE_SOURCE,
                            help="module page source staged as module-entorhinal.md")
    assembly.add_argument("--dry-run", action="store_true")
    candidate = commands.add_parser("verify-candidate",
                                    help="check a finished candidate's release files and copy them unchanged")
    candidate.add_argument("directory", type=Path)
    candidate.add_argument("output", type=Path)
    candidate.add_argument("version")
    candidate.add_argument("--expected-digest", required=True, help="digest printed by the candidate's assemble step")
    candidate.add_argument("--page", type=Path, default=MODULE_PAGE_SOURCE,
                           help="module page the candidate must have published")
    candidate.add_argument("--dry-run", action="store_true")
    digest = commands.add_parser("candidate-digest", help="print the digest of a downloaded release-assets folder")
    digest.add_argument("directory", type=Path)
    commands.add_parser("parse-candidate-tag", help="read a tag message on stdin and print its candidate settings")
    commands.add_parser("check-floor")
    commands.add_parser("stores", help="print the stores object of release-manifest.json")
    commands.add_parser("restore", help="print the restore object of release-manifest.json")
    args = parser.parse_args()
    try:
        if args.command == "pack":
            pack(args)
        elif args.command == "check-binary":
            check_binary(args.executable, args.version, args.revision)
        elif args.command == "check-glibc":
            check_glibc(args)
        elif args.command == "verify-target":
            verify_target(args)
        elif args.command == "assemble":
            assemble(args)
        elif args.command == "verify-candidate":
            verify_candidate(args)
        elif args.command == "candidate-digest":
            print(candidate_digest(args.directory))
        elif args.command == "parse-candidate-tag":
            parse_candidate_tag()
        elif args.command == "check-floor":
            print(f"requires_core: {core_floor(dry_run=False)}")
        elif args.command == "stores":
            print(json.dumps(store_versions()))
        elif args.command == "restore":
            print(json.dumps(RESTORE_DECLARATION))
    except (BadZipFile, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"release assets: {error}\n")


if __name__ == "__main__":
    main()
