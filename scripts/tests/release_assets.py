"""Exercise the release asset format and verification without building Rust."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import warnings
from zipfile import ZipFile, ZipInfo

from scripts.release import assets, third_party_notices


REVISION = "a" * 40
VERSION = "0.1.0"
BINARY = "ck-entorhinal"
TARGETS = ("darwin-arm64", "darwin-x64", "linux-x64", "linux-arm64", "windows-x64", "windows-arm64")
NOTICES = "THIRD-PARTY-NOTICES.md"
NOTICES_BYTES = b"# Third-party notices\n\nFixture license text.\n"
PAGE = "module-entorhinal.md"
PAGE_BYTES = b"# Entorhinal\n\nFixture module page.\n"
READELF_2_28 = """\
Version definition section '.gnu.version_d' contains 1 entry:
  0x0000: Rev: 1  Flags: none  Index: 2  Cnt: 1  Name: GLIBC_2.38

Version needs section '.gnu.version_r' contains 1 entry:
  0x0000: Version: 1  File: libc.so.6  Cnt: 2
  0x0010:   Name: GLIBC_2.28  Flags: none  Version: 3
  0x0020:   Name: GLIBC_2.4  Flags: none  Version: 4
"""


class ReleaseAssets(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.source = self.root / "source"
        self.source.mkdir()
        self.built = self.root / "built"
        self.page = self.root / "entorhinal.md"
        self.page.write_bytes(PAGE_BYTES)
        # A different name on disk shows that packing sets the name in the ZIP.
        self.notices = self.root / "generated-notices.md"
        self.notices.write_bytes(NOTICES_BYTES)

    def pack(self, target):
        assets.pack(argparse.Namespace(source=self.source, directory=self.built, target=target,
                                       notices=self.notices))

    def args(self, target):
        return argparse.Namespace(directory=self.built, target=target, revision=REVISION, version=VERSION)

    def build_fixture(self, *, version=VERSION, manifest_fields=None):
        executable = self.source / BINARY
        manifest = {
            "module_id": "entorhinal", "module_version": VERSION, "registration_channel": True,
            "provenance": {"build_git_sha": REVISION},
        }
        if manifest_fields:
            manifest.update(manifest_fields)
        executable.write_text(f'''#!/usr/bin/env python3
import pathlib, sys
assert pathlib.Path(sys.argv[0]).name == "ck-entorhinal"
if sys.argv[1] == "--version":
    print("ck-entorhinal {version}")
elif sys.argv[1] == "--manifest":
    print({json.dumps(manifest)!r})
else:
    sys.exit(2)
''', encoding="utf-8")
        executable.chmod(0o755)
        self.pack("linux-x64")

    def test_checksum_follows_verifying_the_archived_binary(self):
        self.build_fixture()
        # Verification has to use the packaged bytes, not the build directory.
        (self.source / BINARY).unlink()
        assets.verify_target(self.args("linux-x64"))
        archive = self.built / "ck-entorhinal-linux-x64.zip"
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        self.assertEqual(archive.with_suffix(".zip.sha256").read_bytes(), f"{digest}  {archive.name}\n".encode())

    def test_bad_binary_metadata_leaves_no_checksum(self):
        cases = (
            ("9.8.7", {}, "unexpected --version"),
            (VERSION, {"module_id": "other"}, "must declare entorhinal"),
            (VERSION, {"module_version": "9.8.7"}, "must declare entorhinal"),
            (VERSION, {"registration_channel": 1}, "registration_channel true"),
            (VERSION, {"provenance": {"build_git_sha": "b" * 40}}, "--manifest provenance reports"),
            (VERSION, {"provenance": {}}, "--manifest provenance reports None"),
        )
        for index, (version, fields, message) in enumerate(cases):
            with self.subTest(version=version, fields=fields):
                self.built = self.root / f"built-{index}"
                self.build_fixture(version=version, manifest_fields=fields)
                with self.assertRaisesRegex(ValueError, message):
                    assets.verify_target(self.args("linux-x64"))
                self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_verify_refuses_a_zip_with_a_placement_link(self):
        self.build_fixture()
        archive = self.built / "ck-entorhinal-linux-x64.zip"
        with ZipFile(archive, "a") as zipped:
            zipped.writestr("ck-projects", BINARY)
        with self.assertRaisesRegex(ValueError, "expected only a nonempty ck-entorhinal"):
            assets.verify_target(self.args("linux-x64"))
        self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_pack_refuses_a_missing_or_empty_binary_or_notices_file(self):
        binary = self.source / BINARY
        cases = (
            (binary, None), (binary, b""), (self.notices, None), (self.notices, b""),
        )
        for path, content in cases:
            with self.subTest(path=path.name, content=content):
                binary.write_bytes(b"fixture")
                self.notices.write_bytes(NOTICES_BYTES)
                if content is None:
                    path.unlink()
                else:
                    path.write_bytes(content)
                with self.assertRaisesRegex(ValueError, f"{re.escape(path.name)}: missing or empty"):
                    self.pack("linux-x64")
                self.assertFalse(self.built.exists())

    def test_pack_command_requires_notices(self):
        result = subprocess.run(
            [sys.executable, assets.__file__, "pack", str(self.source), str(self.built), "linux-x64"],
            capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 2)
        self.assertIn("the following arguments are required: --notices", result.stderr)

    def test_verify_and_assembly_refuse_any_other_zip_contents(self):
        good = ((BINARY, b"fixture"), (NOTICES, NOTICES_BYTES))
        cases = {
            "no notices": good[:1],
            "no binary": good[1:],
            "empty notices": (good[0], (NOTICES, b"")),
            "empty binary": ((BINARY, b""), good[1]),
            "extra entry": (*good, ("README.md", b"extra")),
            "repeated notices": (*good, good[1]),
            "notices in a folder": (good[0], (f"docs/{NOTICES}", NOTICES_BYTES)),
        }
        self.make_inventory()
        archive = self.built / f"{BINARY}-linux-x64.zip"
        sidecar = archive.with_suffix(".zip.sha256")
        for index, (label, entries) in enumerate(cases.items()):
            with self.subTest(label):
                with warnings.catch_warnings(), ZipFile(archive, "w") as zipped:
                    warnings.simplefilter("ignore", UserWarning)
                    for name, content in entries:
                        info = ZipInfo(name)
                        info.external_attr = (stat.S_IFREG | 0o755) << 16
                        zipped.writestr(info, content)
                sidecar.unlink(missing_ok=True)
                with self.assertRaisesRegex(ValueError, f"expected only a nonempty {BINARY} and {NOTICES}"):
                    assets.verify_target(self.args("linux-x64"))
                self.assertFalse(sidecar.exists())
                sidecar.write_bytes(assets.checksum(archive))
                with self.assertRaisesRegex(ValueError, f"expected only a nonempty {BINARY} and {NOTICES}"):
                    self.assemble(self.root / f"release-{index}", dry_run=True)

    def test_verify_refuses_a_unix_binary_without_an_executable_mode(self):
        self.build_fixture()
        archive = self.built / f"{BINARY}-linux-x64.zip"
        for mode in (stat.S_IFREG | 0o644, stat.S_IFLNK | 0o755):
            with self.subTest(mode=oct(mode)):
                with ZipFile(archive, "w") as zipped:
                    info = ZipInfo(BINARY)
                    info.external_attr = mode << 16
                    zipped.writestr(info, b"fixture")
                    zipped.writestr(NOTICES, NOTICES_BYTES)
                with self.assertRaisesRegex(ValueError, "must be a regular executable"):
                    assets.verify_target(self.args("linux-x64"))

    def test_windows_archives_are_checked_for_runtime_imports_before_they_run(self):
        for target in ("windows-x64", "windows-arm64"):
            path = self.source / f"{BINARY}.exe"
            path.write_text("fixture", encoding="utf-8")
            self.pack(target)
            refused = subprocess.CalledProcessError(1, ["check_windows_imports.py"])
            with self.subTest(target=target), patch.object(
                    assets.subprocess, "run", side_effect=refused) as run, patch.object(
                    assets, "check_binary") as started:
                with self.assertRaises(subprocess.CalledProcessError):
                    assets.verify_target(self.args(target))
                command = run.call_args.args[0]
                self.assertEqual(Path(command[1]).name, "check_windows_imports.py")
                self.assertEqual(Path(command[2]).name, f"{BINARY}.exe")
                started.assert_not_called()
        self.assertEqual(list(self.built.glob("*.sha256")), [])

    def check_glibc(self, versions):
        # Feed fixture output to the real command without needing ELF binaries.
        readelf = self.root / "readelf"
        readelf.write_text('''#!/bin/sh
test "$#" = 4 && test "$1 $2 $3" = '--wide --version-info --' || exit 2
cat "$4"
''', encoding="utf-8")
        readelf.chmod(0o755)
        for binary, output in versions.items():
            if output is not None:
                (self.root / binary).write_text(output, encoding="utf-8")
        path = os.pathsep.join((str(self.root), os.defpath))
        return subprocess.run(
            [sys.executable, str(Path(assets.__file__).resolve()), "check-glibc", *versions],
            cwd=self.root, env=dict(os.environ, PATH=path), capture_output=True, text=True,
        )

    def test_glibc_gate_accepts_2_28_and_ignores_version_definitions(self):
        result = self.check_glibc({BINARY: READELF_2_28})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f"{BINARY}: requires GLIBC_2.28 (limit GLIBC_2.28)", result.stdout)

    def test_glibc_gate_rejects_a_weak_2_29_requirement(self):
        result = self.check_glibc({
            BINARY: READELF_2_28,
            "other-binary": """\
Version needs section '.gnu.version_r' contains 1 entry:
  0x0000: Version: 1  File: libc.so.6  Cnt: 1
  0x0010:   Name: GLIBC_2.29  Flags: WEAK  Version: 3
""",
        })
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("other-binary: requires GLIBC_2.29", result.stdout)
        self.assertIn("glibc requirement exceeds GLIBC_2.28: other-binary", result.stderr)

    def test_glibc_gate_fails_when_readelf_fails(self):
        result = self.check_glibc({BINARY: None})
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("returned non-zero exit status", result.stderr)

    def make_inventory(self):
        for target in TARGETS:
            if target == "linux-x64":
                self.build_fixture()
                expected_names = [BINARY, NOTICES]
            elif target.startswith("darwin-"):
                archive = self.built / f"{BINARY}-{target}.zip"
                self.built.mkdir(parents=True, exist_ok=True)
                app_entries = [
                    (f"CortexKit.app/Contents/MacOS/{BINARY}", f"fixture for {target}\n".encode("utf-8"), 0o755),
                    ("CortexKit.app/Contents/Info.plist", b"<plist/>", 0o644),
                    ("CortexKit.app/Contents/Resources/CortexKit.icns", b"icns", 0o644),
                    (f"CortexKit.app/Contents/Resources/{NOTICES}", NOTICES_BYTES, 0o644),
                    ("CortexKit.app/Contents/_CodeSignature/CodeResources", b"<plist/>", 0o644),
                ]
                with ZipFile(archive, "w") as zipped:
                    for entry_name, payload, mode in app_entries:
                        info = ZipInfo(entry_name)
                        info.external_attr = (stat.S_IFREG | mode) << 16
                        zipped.writestr(info, payload)
                expected_names = [entry_name for entry_name, _, _ in app_entries]
            else:
                name = BINARY + (".exe" if target.startswith("windows-") else "")
                path = self.source / name
                path.write_text(f"fixture for {target}\n", encoding="utf-8")
                path.chmod(0o755)
                self.pack(target)
                expected_names = [name, NOTICES]
            archive = self.built / f"{BINARY}-{target}.zip"
            with ZipFile(archive) as zipped:
                self.assertEqual(zipped.namelist(), expected_names)
                notices_member = f"CortexKit.app/Contents/Resources/{NOTICES}" if target.startswith("darwin-") else NOTICES
                self.assertEqual(zipped.read(notices_member), NOTICES_BYTES)
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            archive.with_suffix(".zip.sha256").write_bytes(f"{digest}  {archive.name}\n".encode())

    def assemble(self, output, *, dry_run=False, page=None):
        assets.assemble(argparse.Namespace(directory=self.built, output=output, version=VERSION,
                                            dry_run=dry_run, page=self.page if page is None else page))

    def test_rehearsal_and_release_keep_all_targets_but_release_needs_a_floor(self):
        self.make_inventory()
        dry = self.root / "dry"
        release = self.root / "release"
        for floor in ("", "01.2.3", "1.2.3-alpha"):
            with self.subTest(floor=floor), patch.dict(os.environ, {"ENTORHINAL_REQUIRES_CORE": floor}):
                with self.assertRaisesRegex(ValueError, "ENTORHINAL_REQUIRES_CORE must be set"):
                    self.assemble(release)
        with patch.dict(os.environ, {"ENTORHINAL_REQUIRES_CORE": ""}):
            self.assemble(dry, dry_run=True)
        with patch.dict(os.environ, {"ENTORHINAL_REQUIRES_CORE": "1.2.3"}):
            self.assemble(release)
        # The Rust test compares these values with a real store and
        # cortexkit-restore's manifest validator.
        reported = subprocess.check_output([sys.executable, assets.__file__, "stores"], text=True)
        stores = json.loads(reported)
        self.assertEqual(list(stores), ["store.db"])
        self.assertIs(type(stores["store.db"]), int)
        restore = json.loads(
            subprocess.check_output([sys.executable, assets.__file__, "restore"], text=True)
        )
        self.assertEqual(restore, {"how": "command", "how_joined": "command", "check_first": True, "copies": True})
        manifest = {
            "binaries": {BINARY: {"reports": VERSION}},
            "stores": stores,
            "restore": restore,
        }
        published = json.loads((release / "release-manifest.json").read_text())
        self.assertEqual(json.loads((dry / "release-manifest.json").read_text()), manifest)
        self.assertEqual(published, {**manifest, "requires_core": "1.2.3"})
        expected = {f"ck-entorhinal-{target}.zip{suffix}" for target in TARGETS for suffix in ("", ".sha256")}
        expected.update({PAGE, f"{PAGE}.sha256", "release-manifest.json"})
        self.assertEqual({p.name for p in dry.iterdir()}, expected)
        self.assertEqual({p.name for p in release.iterdir()}, expected)
        for output in (dry, release):
            self.assertEqual((output / PAGE).read_bytes(), PAGE_BYTES)
            digest = hashlib.sha256(PAGE_BYTES).hexdigest()
            self.assertEqual((output / f"{PAGE}.sha256").read_bytes(), f"{digest}  {PAGE}\n".encode())

        with ZipFile(release / "ck-entorhinal-linux-x64.zip") as zipped:
            executable = Path(zipped.extract(BINARY, self.root / "unpacked"))
        executable.chmod(0o755)
        reported = subprocess.check_output([str(executable), "--version"], text=True)
        self.assertIn(published["binaries"][BINARY]["reports"], reported)

    def test_assembly_refuses_an_unexpected_asset(self):
        self.make_inventory()
        (self.built / "ck-projects-linux-x64.zip").touch()
        with patch.dict(os.environ, {"ENTORHINAL_REQUIRES_CORE": "1.2.3"}):
            with self.assertRaisesRegex(ValueError, "wrong asset inventory.*ck-projects-linux-x64.zip"):
                self.assemble(self.root / "release")

    def test_assembly_refuses_legacy_inventory_without_windows_arm64(self):
        self.make_inventory()
        for suffix in (".zip", ".zip.sha256"):
            (self.built / f"ck-entorhinal-windows-arm64{suffix}").rename(self.built / f"ck-entorhinal-freebsd-x64{suffix}")
        with patch.dict(os.environ, {"ENTORHINAL_REQUIRES_CORE": "1.2.3"}):
            with self.assertRaisesRegex(ValueError, "missing .*windows-arm64.*unexpected .*freebsd-x64"):
                self.assemble(self.root / "release")

    def test_assembly_refuses_five_target_inventory_without_darwin_x64(self):
        self.make_inventory()
        for suffix in (".zip", ".zip.sha256"):
            (self.built / f"ck-entorhinal-darwin-x64{suffix}").unlink()
        with patch.dict(os.environ, {"ENTORHINAL_REQUIRES_CORE": "1.2.3"}):
            with self.assertRaisesRegex(ValueError, "missing .*darwin-x64"):
                self.assemble(self.root / "release")

    def test_assembly_refuses_corrupt_windows_archives(self):
        for arch in ("x64", "arm64"):
            with self.subTest(arch=arch), patch.dict(os.environ, {"ENTORHINAL_REQUIRES_CORE": "1.2.3"}):
                self.built = self.root / f"built-{arch}"
                self.make_inventory()
                archive = self.built / f"ck-entorhinal-windows-{arch}.zip"
                archive.write_bytes(b"not the archived binary")
                with self.assertRaisesRegex(ValueError, rf"{archive.name}.sha256: checksum does not match"):
                    self.assemble(self.root / f"release-{arch}")

    def test_assembly_stages_the_module_page_as_a_byte_copy(self):
        self.make_inventory()
        source = self.root / "custom-entorhinal.md"
        content = "# Entorhinal\n\nByte copy \u00e9.\n".encode("utf-8") + b"\x00\xff"
        source.write_bytes(content)
        with patch.dict(os.environ, {"ENTORHINAL_REQUIRES_CORE": "1.2.3"}):
            self.assemble(self.root / "release", page=source)
        staged = self.root / "release" / PAGE
        self.assertEqual(staged.read_bytes(), content)
        digest = hashlib.sha256(content).hexdigest()
        self.assertEqual((self.root / "release" / f"{PAGE}.sha256").read_bytes(),
                         f"{digest}  {PAGE}\n".encode())

    def test_assembly_refuses_a_missing_module_page(self):
        self.make_inventory()
        missing = self.root / "no-such-page.md"
        with patch.dict(os.environ, {"ENTORHINAL_REQUIRES_CORE": "1.2.3"}):
            with self.assertRaisesRegex(ValueError, "docs/module/entorhinal.md is missing"):
                self.assemble(self.root / "release", page=missing)
        self.assertFalse((self.root / "release").exists())

    def migrations_source(self, versions, *, count=None, harmless=()):
        source = self.root / "lib.rs"
        entries = "".join(f"    Migration {{\n        version: {version},\n        statements: SQL,\n    }},\n"
                          for version in versions)
        if harmless:
            harmless_entries = "".join(
                f"    HarmlessStep {{\n        version: {version},\n        because: \"additive\",\n    }},\n"
                for version in harmless
            )
            harmless_table = f"const HARMLESS_MIGRATIONS: &[HarmlessStep] = &[\n{harmless_entries}];\n"
        else:
            harmless_table = "const HARMLESS_MIGRATIONS: &[HarmlessStep] = &[];\n"
        source.write_text(f"const MIGRATIONS: [Migration; {len(versions) if count is None else count}] = [\n"
                          f"{entries}];\n\n{harmless_table}\nstruct Other {{\n    version: 999,\n}}\n",
                          encoding="utf-8")
        return source

    def test_store_version_is_the_last_required_migration(self):
        self.assertEqual(assets.store_versions(self.migrations_source([1, 2, 7])), {"store.db": 7})
        self.assertEqual(assets.store_versions(self.migrations_source([2147483647])), {"store.db": 2147483647})
        self.assertEqual(
            assets.store_versions(self.migrations_source([1, 2, 7, 8, 9], harmless=[8, 9])),
            {"store.db": 7},
        )
        self.assertEqual(
            assets.store_versions(self.migrations_source([1, 2, 7, 8, 9], harmless=[8])),
            {"store.db": 9},
        )

    def test_malformed_or_missing_store_versions_are_refused(self):
        cases = (
            ([], None, (), "needs a version from 1 to 2147483647"),
            ([0], None, (), "needs a version from 1 to 2147483647"),
            ([1, 2147483648], None, (), "needs a version from 1 to 2147483647"),
            ([1, "LATEST"], None, (), "expected 2 MIGRATIONS versions in rising order; read 1"),
            ([1, "-2"], None, (), "expected 2 MIGRATIONS versions in rising order; read 1"),
            ([1, 2], 3, (), "expected 3 MIGRATIONS versions in rising order; read 2"),
            ([2, 1], None, (), "in rising order"),
            ([1, 1], None, (), "in rising order"),
            ([1, 2], None, (99,), "unknown version"),
            ([1, 2], None, (2, 2), "malformed or duplicate HARMLESS_MIGRATIONS"),
            ([1, 2], None, ("LATEST",), "malformed or duplicate HARMLESS_MIGRATIONS"),
            ([1, 2], None, (1, 2), "needs at least one required migration"),
        )
        for versions, count, harmless, message in cases:
            with self.subTest(versions=versions, count=count, harmless=harmless):
                with self.assertRaisesRegex(ValueError, message):
                    assets.store_versions(self.migrations_source(versions, count=count, harmless=harmless))
        renamed = self.root / "renamed.rs"
        renamed.write_text("const STEPS: [Migration; 0] = [\n];\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "expected one MIGRATIONS table; found 0"):
            assets.store_versions(renamed)
        missing_harmless = self.root / "missing_harmless.rs"
        missing_harmless.write_text("const MIGRATIONS: [Migration; 1] = [\n    Migration {\n        version: 1,\n        statements: SQL,\n    },\n];\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "expected one HARMLESS_MIGRATIONS table; found 0"):
            assets.store_versions(missing_harmless)

    def test_assembly_writes_nothing_without_a_store_version(self):
        self.make_inventory()
        refused = ValueError("no store version")
        with patch.object(assets, "store_versions", side_effect=refused):
            with self.assertRaisesRegex(ValueError, "no store version"):
                self.assemble(self.root / "release", dry_run=True)
        self.assertFalse((self.root / "release").exists())


class ThirdPartyNotices(unittest.TestCase):
    def test_only_linux_targets_name_glibc_and_zig(self):
        for triple in ("x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu"):
            self.assertEqual(third_party_notices.step_target(triple),
                             ["--target", f"{triple}.2.28", "--linker", "zig"])
        for triple in ("aarch64-apple-darwin", "x86_64-apple-darwin", "x86_64-pc-windows-msvc", "aarch64-pc-windows-msvc"):
            self.assertEqual(third_party_notices.step_target(triple), ["--target", triple])

    def test_runs_the_pinned_step_from_a_local_clone(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            commons = root / "commons"
            step = commons / third_party_notices.STEP
            step.mkdir(parents=True)
            # The stand-in step records how it was started and what was checked out beside it.
            (step / "notices.py").write_text('''import json, os, pathlib, sys
checkout = pathlib.Path(__file__).resolve().parents[3]
files = sorted(str(p.relative_to(checkout).as_posix()) for p in checkout.rglob("*")
               if p.is_file() and ".git" not in p.relative_to(checkout).parts)
pathlib.Path(sys.argv[-1]).write_text(json.dumps([os.getcwd(), sys.argv[1:], files]))
''', encoding="utf-8")
            (commons / "unrelated.txt").write_text("not needed\n", encoding="utf-8")
            git = ["git", "-C", str(commons), "-c", "user.name=Test", "-c", "user.email=test@example.invalid"]
            for command in (["init", "--quiet"], ["add", "."],
                            ["-c", "commit.gpgsign=false", "commit", "--quiet", "-m", "step"]):
                subprocess.run([*git, *command], check=True)
            revision = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()

            inputs = ["--manifest-paths", "crates/entorhinal-module/Cargo.toml",
                      "--target", "x86_64-unknown-linux-gnu.2.28", "--linker", "zig",
                      "--program-name", "Fonsos and Projects"]
            for mode, option in (("generate", "--output"), ("check", "--archive")):
                record = root / f"{mode}.json"
                args = third_party_notices.parse_args(
                    [mode, "--target", "x86_64-unknown-linux-gnu", option, str(record)])
                with patch.object(third_party_notices, "PIN", revision), patch.dict(
                        os.environ, {"CORTEXKIT_COMMONS_REPOSITORY": str(commons)}):
                    third_party_notices.run(args)
                directory, arguments, files = json.loads(record.read_text(encoding="utf-8"))
                self.assertEqual(Path(directory), third_party_notices.ROOT)
                self.assertEqual(arguments, [mode, *inputs, option, str(record)])
                self.assertEqual(files, [f"{third_party_notices.STEP}/notices.py"])
