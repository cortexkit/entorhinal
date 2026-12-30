"""Unit tests for release path remapping, binary path leaks and candidate reuse.

Run from the repository root with:
    python3 -m unittest discover -s scripts/release -v
"""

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
import textwrap
import unittest
from unittest.mock import patch
from zipfile import ZipFile, ZipInfo

try:
    from scripts.release import assets, remap_paths, third_party_notices
except ImportError:
    import assets
    import remap_paths
    import third_party_notices


REVISION = "a" * 40
VERSION = "0.1.0"
BINARY = "ck-entorhinal"


def fake_short(path):
    """Simulate Windows 8.3 names for the folders that aws-lc-sys shortens."""
    table = {
        "runneradmin": "RUNNER~1",
        "entorhinal": "ENTORH~1",
        "index.crates.io-1949cf8c6b5b557f": "INDEXC~1",
        "aws-lc-sys-0.47.0": "AWS-LC~1.0",
    }
    parts = path.replace("/", "\\").split("\\")
    return "\\".join(table.get(part, part) for part in parts)


def apply_clang_macro_map(path, flags):
    """Apply clang's longest-matching-prefix -fmacro-prefix-map rule."""
    mappings = []
    for flag in flags:
        if flag.startswith("-fmacro-prefix-map="):
            old, new = flag[len("-fmacro-prefix-map="):].split("=", 1)
            mappings.append((old, new))
    matches = [(old, new) for old, new in mappings if path.startswith(old)]
    if not matches:
        return path
    longest = max(len(old) for old, _ in matches)
    # Equal-length distinct spellings cannot both be prefixes of one string.
    _, new = next((old, new) for old, new in matches if len(old) == longest)
    return new + path[longest:]


def apply_cl_msvc_trimfile(path, flags):
    """Apply cl.exe's last -d1trimfile prefix rule."""
    prefix = None
    for flag in flags:
        if flag.startswith("-d1trimfile:") or flag.startswith("/d1trimfile:"):
            prefix = flag.split(":", 1)[1]
    if prefix and path.lower().startswith(prefix.lower()):
        return path[len(prefix):]
    return path


class RemapPaths(unittest.TestCase):
    def test_rustflags_rename_root_cargo_home_and_sysroot_with_longest_last(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp).resolve()
            real_root = base / "real-root"
            real_root.mkdir()
            link_root = base / "link-root"
            link_root.symlink_to(real_root, target_is_directory=True)
            cargo = base / "cargo"
            cargo.mkdir()
            sysroot = base / "sysroot"
            sysroot.mkdir()

            flags = remap_paths.rust_remap_flags(
                str(link_root), str(cargo), str(sysroot), is_windows=False)

            self.assertEqual(flags, remap_paths.rust_remap_flags(
                str(link_root), str(cargo), str(sysroot), is_windows=False))
            parsed = []
            for flag in flags:
                self.assertTrue(flag.startswith("--remap-path-prefix="))
                pair = flag[len("--remap-path-prefix="):]
                old, new = pair.split("=", 1)
                parsed.append((old, new))
            replacements = dict(parsed)
            self.assertEqual(replacements[str(real_root)], "/entorhinal")
            self.assertEqual(replacements[str(link_root)], "/entorhinal")
            self.assertEqual(replacements[str(cargo)], "/cargo")
            self.assertEqual(replacements[str(sysroot)], "/rust")
            # rustc uses the last matching prefix, so lengths must rise in order.
            lengths = [len(old) for old, _ in parsed]
            self.assertEqual(lengths, sorted(lengths))

    def test_rustflags_cover_windows_backslash_forward_slash_and_8_3_spellings(self):
        flags = remap_paths.rust_remap_flags(
            "D:\\a\\entorhinal\\entorhinal",
            "C:\\Users\\runneradmin\\.cargo",
            "C:\\Users\\runneradmin\\.rustup\\toolchains\\stable",
            short=fake_short,
            is_windows=True,
        )
        by_old = dict(
            flag[len("--remap-path-prefix="):].split("=", 1) for flag in flags)

        for spelling in (
            "D:\\a\\entorhinal\\entorhinal",
            "D:/a/entorhinal/entorhinal",
            "D:\\a\\ENTORH~1\\ENTORH~1",
        ):
            self.assertEqual(by_old[spelling], "/entorhinal", spelling)
        for spelling in (
            "C:\\Users\\runneradmin\\.cargo",
            "C:/Users/runneradmin/.cargo",
            "C:\\Users\\RUNNER~1\\.cargo",
            "C:/Users/RUNNER~1/.cargo",
        ):
            self.assertEqual(by_old[spelling], "/cargo", spelling)

    def test_windows_arm64_cflags_use_xclang_macro_map_and_strip_cargo_home(self):
        cflags = remap_paths.c_macro_flags(
            "aarch64-pc-windows-msvc",
            "C:\\Users\\runneradmin\\.cargo",
            short=fake_short,
        )
        self.assertNotIn("-d1trimfile", cflags)
        tokens = cflags.split()
        self.assertEqual(tokens[0::2], ["-Xclang"] * (len(tokens) // 2))

        cargo_paths = [
            r"C:\Users\runneradmin\.cargo\registry\src\index.crates.io-abc\ring-0.17.14\crypto\foo.c",
            "C:/Users/runneradmin/.cargo/registry/src/index.crates.io-abc/ring-0.17.14/crypto/foo.c",
            r"C:\Users\RUNNER~1\.cargo\registry\src\INDEXC~1\ring-0.17.14\crypto\foo.c",
        ]
        cc1_flags = []
        it = iter(tokens)
        for token in it:
            self.assertEqual(token, "-Xclang")
            cc1_flags.append(next(it))
        for path in cargo_paths:
            mapped = apply_clang_macro_map(path, cc1_flags)
            self.assertNotIn("runneradmin", mapped.lower(), mapped)
            self.assertNotIn("RUNNER~1", mapped, mapped)
            self.assertTrue(mapped.endswith("ring-0.17.14/crypto/foo.c")
                            or mapped.endswith("ring-0.17.14\\crypto\\foo.c"), mapped)

    def test_windows_x64_cflags_have_one_trimfile_flag_and_strip_cargo_home(self):
        for input_path in (r"C:\Users\runneradmin\.cargo", "C:/Users/runneradmin/.cargo"):
            cflags = remap_paths.c_macro_flags(
                "x86_64-pc-windows-msvc", input_path, short=fake_short)
            self.assertEqual(cflags, r"-d1trimfile:C:\Users\runneradmin\.cargo")
            self.assertEqual(len(cflags.split()), 1)
            ring_path = r"C:\Users\runneradmin\.cargo\registry\src\index.crates.io-abc\ring-0.17.14\crypto\foo.c"
            mapped = apply_cl_msvc_trimfile(ring_path, [cflags])
            self.assertEqual(mapped, r"\registry\src\index.crates.io-abc\ring-0.17.14\crypto\foo.c")

    def test_aws_lc_cflags_remove_8_3_aws_lc_name_and_user_folder(self):
        manifest = r"C:\Users\runneradmin\.cargo\registry\src\index.crates.io-1949cf8c6b5b557f\aws-lc-sys-0.47.0"
        short_manifest = fake_short(manifest)
        self.assertIn("AWS-LC~1.0", short_manifest)

        # x64: cl.exe sees CFLAGS first and AWS_LC_SYS_CFLAGS (as CFLAGS_<target>) last.
        cargo_home = r"C:\Users\runneradmin\.cargo"
        cflags = remap_paths.c_macro_flags("x86_64-pc-windows-msvc", cargo_home, short=fake_short)
        aws_flags = remap_paths.aws_lc_cflags(
            "x86_64-pc-windows-msvc", manifest, short=fake_short, is_windows=True)
        combined = (cflags + " " + aws_flags).split()
        for source in (
            short_manifest + r"\aws-lc\crypto\foo.c",
            short_manifest + r"\include\openssl\crypto.h",
        ):
            mapped = apply_cl_msvc_trimfile(source, combined)
            self.assertEqual(mapped, "\\" + source[len(short_manifest) + 1:])
            self.assertEqual(assets.find_build_path_leaks(mapped.encode(), {}), [])

        # arm64: clang-cl / clang pick the longest matching -fmacro-prefix-map.
        arm_cflags = remap_paths.c_macro_flags("aarch64-pc-windows-msvc", cargo_home, short=fake_short)
        arm_aws = remap_paths.aws_lc_cflags(
            "aarch64-pc-windows-msvc", manifest, short=fake_short, is_windows=True)
        tokens = (arm_cflags + " " + arm_aws).split()
        cc1_flags = []
        it = iter(tokens)
        for token in it:
            self.assertEqual(token, "-Xclang")
            cc1_flags.append(next(it))
        for source in (
            short_manifest + r"\aws-lc\crypto\foo.c",
            short_manifest.replace("\\", "/") + "/aws-lc/crypto/foo.c",
            manifest + r"\aws-lc\crypto\bar.c",
        ):
            mapped = apply_clang_macro_map(source, cc1_flags)
            self.assertTrue(mapped.startswith("/aws-lc"), mapped)
            self.assertEqual(assets.find_build_path_leaks(mapped.encode(), {}), [])


class BinaryPathLeaks(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.executable = self.root / BINARY

    def write_fixture(self, extra_text=""):
        manifest = {
            "module_id": "entorhinal",
            "module_version": VERSION,
            "registration_channel": True,
            "provenance": {"build_git_sha": REVISION},
        }
        manifest_json = json.dumps(manifest).replace("'", "'\"'\"'")
        body = f"""#!/bin/sh
case "$1" in
  --version) printf '%s\\n' '{BINARY} {VERSION}' ;;
  --manifest) printf '%s\\n' '{manifest_json}' ;;
  *) exit 2 ;;
esac
"""
        if extra_text:
            body += "# embedded note: " + extra_text.replace("\n", " ") + "\n"
        self.executable.write_text(body, encoding="utf-8")
        self.executable.chmod(0o755)

    def check(self):
        assets.check_binary(self.executable, VERSION, REVISION, label="fixture")

    def test_clean_binary_passes_with_runner_env_vars_set(self):
        self.write_fixture("/entorhinal/src/main.rs /cargo/registry/src/ring-0.17.14/lib.rs")
        runner_env = {
            "PATH": os.environ.get("PATH", ""),
            "HOME": "/Users/runner",
            "USERPROFILE": r"C:\Users\runneradmin",
            "CARGO_HOME": "/Users/runner/.cargo",
            "GITHUB_WORKSPACE": "/Users/runner/work/entorhinal/entorhinal",
            "RUNNER_TEMP": "/Users/runner/work/_temp",
        }
        with patch.dict(os.environ, runner_env, clear=True):
            self.check()

    def test_literal_build_paths_in_binary_are_refused(self):
        leaks = (
            ("/Users/someone/work/entorhinal/src/main.rs", "/Users/"),
            ("/home/runner/work/entorhinal/crates/lib.rs", "/home/runner/"),
            ("/HOME/runner/work/entorhinal/crates/lib.rs", "/home/runner/"),
            (r"c:\users\runneradmin\.cargo\registry\src\foo.c", "C:\\Users\\"),
            ("C:/Users/runneradmin/project/main.rs", "C:/Users/"),
            (r"C:\Users\RUNNER~1\.cargo\registry\src\INDEXC~1\AWS-LC~1.0\crypto\foo.c", "AWS-LC~"),
            (r"\registry\src\AWS-LC~1.0\crypto\foo.c", "AWS-LC~"),
            (r"aws-lc~2.0\out\generated.c", "AWS-LC~"),
        )
        for index, (text, expected_label) in enumerate(leaks):
            with self.subTest(text=text):
                self.write_fixture(text)
                with patch.dict(os.environ, {"PATH": os.environ.get("PATH", "")}, clear=True):
                    if expected_label is None:
                        self.check()
                        continue
                    with self.assertRaisesRegex(ValueError, "leaks build-machine paths") as caught:
                        self.check()
                    self.assertIn(expected_label, str(caught.exception))

    def test_env_folder_values_in_binary_are_refused(self):
        env_paths = {
            "RUNNER_TEMP": "/scratch/runner-temp-9f2c",
            "GITHUB_WORKSPACE": "/scratch/checkout-7ab1",
            "CARGO_HOME": "/scratch/cargo-home-31de",
            "HOME": "/scratch/user-home-88aa",
            "USERPROFILE": r"D:\profiles\runner-x9",
        }
        for name, folder in env_paths.items():
            for embedded in (folder, folder.replace("\\", "/")):
                with self.subTest(name=name, embedded=embedded):
                    self.write_fixture(f"panic at {embedded}/src/file.rs")
                    env = {"PATH": os.environ.get("PATH", ""), name: folder}
                    with patch.dict(os.environ, env, clear=True):
                        with self.assertRaisesRegex(ValueError, name) as caught:
                            self.check()
                        self.assertIn("leaks build-machine paths", str(caught.exception))

    def test_check_binary_cli_exits_nonzero_on_leak_and_zero_when_clean(self):
        clean_env = {"PATH": os.environ.get("PATH", "")}
        self.write_fixture()
        clean = subprocess.run(
            [sys.executable, assets.__file__, "check-binary", str(self.executable), VERSION, REVISION],
            env=clean_env, capture_output=True, text=True)
        self.assertEqual(clean.returncode, 0, clean.stderr)

        self.write_fixture("/Users/buildbot/work/entorhinal/main.rs")
        leaky = subprocess.run(
            [sys.executable, assets.__file__, "check-binary", str(self.executable), VERSION, REVISION],
            env=clean_env, capture_output=True, text=True)
        self.assertEqual(leaky.returncode, 1)
        self.assertIn("leaks build-machine paths", leaky.stderr)


class ReleaseTextAndNoticesConsistency(unittest.TestCase):
    def test_program_name_matches_docs_heading_and_pin_is_a_commit(self):
        docs = (third_party_notices.ROOT / "docs" / "module" / "entorhinal.md").read_text(encoding="utf-8")
        heading = next(line for line in docs.splitlines() if line.startswith("# "))
        self.assertEqual(third_party_notices.PROGRAM_NAME, heading[2:].strip())
        self.assertRegex(third_party_notices.PIN, r"^[0-9a-f]{40}$")


class MacosModuleAppArchive(unittest.TestCase):
    def write_app_zip(self, path, entries):
        with ZipFile(path, "w") as archive:
            for name, content, mode in entries:
                info = ZipInfo(name)
                info.external_attr = mode << 16
                archive.writestr(info, content)

    def test_valid_macos_app_zip_passes_and_extracts_whole_bundle(self):
        for target in ("darwin-arm64", "darwin-x64"):
            with self.subTest(target=target), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                archive_path = root / f"{BINARY}-{target}.zip"
                manifest = json.dumps({
                    "module_id": "entorhinal",
                    "module_version": VERSION,
                    "registration_channel": True,
                    "provenance": {"build_git_sha": REVISION},
                }).replace("'", "'\"'\"'")
                # Probe checks that Info.plist sits beside MacOS/ck-entorhinal,
                # proving verify_target unpacked the entire CortexKit.app bundle.
                program = (
                    "#!/bin/sh\n"
                    "test -f \"$(dirname \"$0\")/../Info.plist\" || exit 9\n"
                    "case \"$1\" in\n"
                    f"  --version) printf '%s\\n' '{BINARY} {VERSION}' ;;\n"
                    f"  --manifest) printf '%s\\n' '{manifest}' ;;\n"
                    "  *) exit 2 ;;\n"
                    "esac\n"
                ).encode()
                entries = [
                    ("CortexKit.app/Contents/Info.plist", b"<plist/>", stat.S_IFREG | 0o644),
                    (f"CortexKit.app/Contents/MacOS/{BINARY}", program, stat.S_IFREG | 0o755),
                    ("CortexKit.app/Contents/Resources/CortexKit.icns", b"icns", stat.S_IFREG | 0o644),
                    ("CortexKit.app/Contents/Resources/THIRD-PARTY-NOTICES.md", b"notices", stat.S_IFREG | 0o644),
                    ("CortexKit.app/Contents/_CodeSignature/CodeResources", b"sig", stat.S_IFREG | 0o644),
                    ("CortexKit.app/Contents/CodeResources", b"ticket", stat.S_IFREG | 0o644),
                ]
                self.write_app_zip(archive_path, entries)
                with patch.dict(os.environ, {"PATH": os.environ.get("PATH", "")}, clear=True):
                    args = type("Args", (), {
                        "directory": root,
                        "target": target,
                        "version": VERSION,
                        "revision": REVISION,
                    })()
                    assets.verify_target(args)
                self.assertTrue(archive_path.with_suffix(".zip.sha256").is_file())

    def test_macos_app_zip_refuses_bare_binary_or_extra_files(self):
        for target in ("darwin-arm64", "darwin-x64"):
            with self.subTest(target=target), tempfile.TemporaryDirectory() as tmp:
                bare = Path(tmp) / "bare.zip"
                self.write_app_zip(bare, [
                    (BINARY, b"bin", stat.S_IFREG | 0o755),
                    ("THIRD-PARTY-NOTICES.md", b"notices", stat.S_IFREG | 0o644),
                ])
                with ZipFile(bare) as archive:
                    with self.assertRaisesRegex(ValueError, "unexpected or empty entry"):
                        assets.archive_member(archive, target)

                missing_plist = Path(tmp) / "missing.zip"
                self.write_app_zip(missing_plist, [
                    (f"CortexKit.app/Contents/MacOS/{BINARY}", b"bin", stat.S_IFREG | 0o755),
                    ("CortexKit.app/Contents/Resources/CortexKit.icns", b"icns", stat.S_IFREG | 0o644),
                    ("CortexKit.app/Contents/Resources/THIRD-PARTY-NOTICES.md", b"notices", stat.S_IFREG | 0o644),
                    ("CortexKit.app/Contents/_CodeSignature/CodeResources", b"sig", stat.S_IFREG | 0o644),
                ])
                with ZipFile(missing_plist) as archive:
                    with self.assertRaisesRegex(ValueError, "missing required app files"):
                        assets.archive_member(archive, target)

    @unittest.skipUnless(shutil.which("sh"), "needs POSIX sh")
    def test_macos_binary_check_refuses_non_system_dylibs(self):
        root = Path(assets.__file__).resolve().parents[2]
        with tempfile.TemporaryDirectory() as tmp:
            scratch = Path(tmp)
            fake_bin = scratch / "bin"
            fake_bin.mkdir()
            release_dir = scratch / "release"
            release_dir.mkdir()
            manifest = json.dumps({
                "module_id": "entorhinal",
                "module_version": VERSION,
                "registration_channel": True,
                "provenance": {"build_git_sha": REVISION},
            }).replace("'", "'\"'\"'")
            prog = release_dir / BINARY
            prog.write_text(
                "#!/bin/sh\n"
                "case \"$1\" in\n"
                f"  --version) printf '%s\\n' '{BINARY} {VERSION}' ;;\n"
                f"  --manifest) printf '%s\\n' '{manifest}' ;;\n"
                "  *) exit 2 ;;\n"
                "esac\n",
                encoding="utf-8",
            )
            prog.chmod(0o755)
            # Fake uname, nm, and otool so the macOS gate runs deterministically on every OS.
            (fake_bin / "uname").write_text("#!/bin/sh\nprintf 'Darwin\\n'\n", encoding="utf-8")
            (fake_bin / "nm").write_text("#!/bin/sh\nprintf '0000000000000000 T _main\\n'\n", encoding="utf-8")
            otool = fake_bin / "otool"
            for tool in (fake_bin / "uname", fake_bin / "nm"):
                tool.chmod(0o755)

            clean_otool = (
                "#!/bin/sh\n"
                "cat <<'EOF'\n"
                "ck-entorhinal:\n"
                "\t/System/Library/Frameworks/Security.framework/Versions/A/Security (compatibility version 1.0.0)\n"
                "\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0)\n"
                "EOF\n"
            )
            otool.write_text(clean_otool, encoding="utf-8")
            otool.chmod(0o755)
            env = {**os.environ, "PATH": f"{fake_bin}{os.pathsep}{os.environ.get('PATH', '')}"}
            cmd = ["sh", "-c", f". ./scripts/check-release-binaries.sh && check_release_binaries '{release_dir}' '{VERSION}' '{REVISION}'"]
            ok = subprocess.run(cmd, cwd=root, env=env, capture_output=True, text=True)
            self.assertEqual(ok.returncode, 0, ok.stdout + ok.stderr)
            self.assertIn("macos dylibs: system libraries only", ok.stdout)

            brew_otool = (
                "#!/bin/sh\n"
                "cat <<'EOF'\n"
                "ck-entorhinal:\n"
                "\t/opt/homebrew/opt/openssl@3/lib/libssl.3.dylib (compatibility version 3.0.0)\n"
                "\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0)\n"
                "EOF\n"
            )
            otool.write_text(brew_otool, encoding="utf-8")
            bad = subprocess.run(cmd, cwd=root, env=env, capture_output=True, text=True)
            self.assertEqual(bad.returncode, 1)
            self.assertIn("links non-system macOS libraries", bad.stderr)
            self.assertIn("/opt/homebrew/opt/openssl@3/lib/libssl.3.dylib", bad.stderr)


class CandidateReuse(unittest.TestCase):
    """Publishing a finished candidate's files instead of rebuilding them."""

    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.page = self.root / "entorhinal.md"
        self.page.write_bytes(b"# Entorhinal\n\nFixture page.\n")
        self.candidate = self.root / "candidate"
        self.output = self.root / "release"
        self.set_floor("1.2.3")
        self.make_candidate()

    def set_floor(self, floor):
        patcher = patch.dict(os.environ, {"ENTORHINAL_REQUIRES_CORE": floor})
        patcher.start()
        self.addCleanup(patcher.stop)

    def make_candidate(self, *, dry_run=False):
        built = self.root / "built"
        built.mkdir()
        for target in assets.TARGETS:
            path = assets.archive_path(built, target)
            with ZipFile(path, "w") as archive:
                if target.startswith("darwin-"):
                    names = sorted(assets.MACOS_APP_FILES)
                else:
                    names = [assets.member_name(target), assets.NOTICES_NAME]
                for name in names:
                    info = ZipInfo(name)
                    info.external_attr = (stat.S_IFREG | 0o755) << 16
                    archive.writestr(info, f"{target} fixture for {name}")
            path.with_suffix(".zip.sha256").write_bytes(assets.checksum(path))
        self.assembled = self.run_cli(
            "assemble", built, self.candidate, VERSION, "--page", self.page, *(["--dry-run"] if dry_run else []))
        self.assertEqual(self.assembled.returncode, 0, self.assembled.stderr)

    def run_cli(self, *args, stdin=""):
        return subprocess.run([sys.executable, assets.__file__, *map(str, args)],
                              input=stdin, capture_output=True, text=True)

    def verify(self, *, digest=None, version=VERSION, dry_run=False):
        """Run verify-candidate, by default with the digest of the files as they are now."""
        flags = ["--dry-run"] if dry_run else []
        return self.run_cli("verify-candidate", self.candidate, self.output, version, "--page", self.page,
                            "--expected-digest", digest or assets.candidate_digest(self.candidate), *flags)

    def assert_refused(self, message, **options):
        result = self.verify(**options)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertRegex(result.stderr, message)
        self.assertFalse(self.output.exists())

    def rewrite_sidecar(self, name):
        (self.candidate / f"{name}.sha256").write_bytes(assets.checksum(self.candidate / name))

    def test_digest_covers_the_sorted_checksum_list_of_all_15_files(self):
        names = sorted(path.name for path in self.candidate.iterdir())
        self.assertEqual(len(names), 15)
        listing = "".join(
            f"{hashlib.sha256((self.candidate / name).read_bytes()).hexdigest()}  {name}\n" for name in names)
        expected = hashlib.sha256(listing.encode("ascii")).hexdigest()
        self.assertEqual(assets.candidate_digest(self.candidate), expected)
        self.assertIn(f"candidate_checksums_sha256: {expected}\n", self.assembled.stdout)
        self.assertEqual(self.run_cli("candidate-digest", self.candidate).stdout, f"{expected}\n")

        # Copying in the opposite order must not matter; changing any file must.
        copy = self.root / "copy"
        copy.mkdir()
        for name in reversed(names):
            (copy / name).write_bytes((self.candidate / name).read_bytes())
        self.assertEqual(assets.candidate_digest(copy), expected)
        for name in names:
            with self.subTest(name=name):
                original = (copy / name).read_bytes()
                (copy / name).write_bytes(original + b"x")
                self.assertNotEqual(assets.candidate_digest(copy), expected)
                (copy / name).write_bytes(original)

    def test_digest_refuses_missing_extra_and_non_regular_files(self):
        extra = self.candidate / "notes.txt"
        extra.touch()
        with self.assertRaisesRegex(ValueError, r"missing \[\]; unexpected \['notes.txt'\]"):
            assets.candidate_digest(self.candidate)
        extra.unlink()
        for name in sorted(path.name for path in self.candidate.iterdir()):
            with self.subTest(name=name):
                content = (self.candidate / name).read_bytes()
                (self.candidate / name).unlink()
                with self.assertRaisesRegex(ValueError, "wrong asset inventory: missing .*" + name):
                    assets.candidate_digest(self.candidate)
                (self.candidate / name).mkdir()
                with self.assertRaisesRegex(ValueError, "expected a regular file"):
                    assets.candidate_digest(self.candidate)
                (self.candidate / name).rmdir()
                (self.candidate / name).write_bytes(content)

    def test_candidate_spec_reads_both_keys_among_prose_or_neither(self):
        digest = "0123456789abcdef" * 4
        both = f"Entorhinal 0.1.0\n\nReuses the tested candidate.\ncandidate_run_id=51827144086\n" \
               f"candidate_checksums_sha256={digest}\n\nThanks!\n"
        self.assertEqual(assets.parse_candidate_spec(both), ("51827144086", digest))
        self.assertEqual(assets.parse_candidate_spec(both.replace("\n", "\r\n")), ("51827144086", digest))
        for text in ("", "\n\n", "Release 0.1.0\n\nThe candidate_run_id= key is not used here.\n"):
            with self.subTest(text=text):
                self.assertEqual(assets.parse_candidate_spec(text), (None, None))

        printed = self.run_cli("parse-candidate-tag", stdin=both)
        self.assertEqual((printed.returncode, printed.stdout),
                         (0, f"candidate_run_id=51827144086\ncandidate_checksums_sha256={digest}\n"))
        printed = self.run_cli("parse-candidate-tag", stdin="Release 0.1.0\n")
        self.assertEqual((printed.returncode, printed.stdout),
                         (0, "candidate_run_id=\ncandidate_checksums_sha256=\n"))

    def test_candidate_spec_refuses_partial_duplicate_and_malformed_keys(self):
        run_id = "candidate_run_id=123"
        digest = "candidate_checksums_sha256=" + "a" * 64
        cases = [
            ([run_id], "without candidate_checksums_sha256"),
            ([digest], "without candidate_run_id"),
            ([run_id, digest, run_id], "candidate_run_id is set more than once"),
            ([run_id, digest, digest], "candidate_checksums_sha256 is set more than once"),
        ]
        for value in ("", "0", "0123", "12a", "-1", " 123", "123 ", "\u0661\u0662"):
            cases.append(([f"candidate_run_id={value}", digest], "candidate_run_id must be"))
        for value in ("", "a" * 63, "a" * 65, "A" * 64, "g" * 64, "a" * 64 + " "):
            cases.append(([run_id, f"candidate_checksums_sha256={value}"], "candidate_checksums_sha256 must be"))
        for lines, message in cases:
            with self.subTest(lines=lines):
                with self.assertRaisesRegex(ValueError, message):
                    assets.parse_candidate_spec("\n".join(lines))
        refused = self.run_cli("parse-candidate-tag", stdin=run_id)
        self.assertEqual((refused.returncode, refused.stdout), (1, ""))
        self.assertIn("without candidate_checksums_sha256", refused.stderr)

    def test_verify_candidate_copies_every_file_unchanged(self):
        result = self.verify()
        self.assertEqual(result.returncode, 0, result.stderr)
        copied = {path.name: path.read_bytes() for path in self.output.iterdir()}
        self.assertEqual(copied, {path.name: path.read_bytes() for path in self.candidate.iterdir()})
        self.assertEqual(len(copied), 15)

        again = self.verify()
        self.assertEqual(again.returncode, 1)
        self.assertIn("File exists", again.stderr)

    def test_verify_candidate_refuses_a_wrong_or_malformed_digest(self):
        self.assert_refused("candidate digest is [0-9a-f]{64}, expected b{64}", digest="b" * 64)
        self.assert_refused("--expected-digest must be 64 lowercase hex", digest="B" * 64)
        self.assert_refused("--expected-digest must be 64 lowercase hex", digest="b" * 63)

    def test_verify_candidate_refuses_a_changed_zip(self):
        name = f"{BINARY}-linux-x64.zip"
        path = self.candidate / name
        digest = assets.candidate_digest(self.candidate)
        content = bytearray(path.read_bytes())
        # Members are stored uncompressed, so this changes one byte of the program.
        content[content.index(b"linux-x64 fixture")] ^= 1
        path.write_bytes(content)
        self.assert_refused("candidate digest is", digest=digest)
        # Each deeper check must hold even if the digest was taken of bad files.
        self.assert_refused("checksum does not match the ZIP")
        self.rewrite_sidecar(name)
        self.assert_refused("Bad CRC-32|ZIP integrity check failed")

        with ZipFile(path, "w") as archive:
            archive.writestr(BINARY, "no license texts")
        self.rewrite_sidecar(name)
        self.assert_refused("expected only a nonempty")

    def test_verify_candidate_refuses_another_module_page(self):
        name = assets.MODULE_PAGE_NAME
        original = (self.candidate / name).read_bytes()
        (self.candidate / name).write_bytes(original + b"edited\n")
        self.rewrite_sidecar(name)
        self.assert_refused("does not match .*entorhinal.md in this checkout")
        (self.candidate / name).write_bytes(original)
        self.assert_refused("checksum does not match the module page")

    def test_verify_candidate_refuses_another_manifest(self):
        self.assert_refused("release-manifest.json: declares", version="9.8.7")
        path = self.candidate / "release-manifest.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        for change in ({"stores": {"store.db": 1}}, {"requires_core": "1.2.4"}, {"extra": True}):
            with self.subTest(change=change):
                path.write_text(json.dumps({**original, **change}), encoding="utf-8")
                self.assert_refused("release-manifest.json: declares")
        path.write_text("not json", encoding="utf-8")
        self.assert_refused("Expecting value")

    def test_only_a_rehearsal_accepts_a_candidate_without_a_core_floor(self):
        path = self.candidate / "release-manifest.json"
        manifest = json.loads(path.read_text(encoding="utf-8"))
        del manifest["requires_core"]
        path.write_text(json.dumps(manifest), encoding="utf-8")
        self.assert_refused("release-manifest.json: declares")
        self.set_floor("")
        self.assert_refused("ENTORHINAL_REQUIRES_CORE must be set")
        result = self.verify(dry_run=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_verify_candidate_refuses_an_unexpected_file(self):
        digest = assets.candidate_digest(self.candidate)
        (self.candidate / "ck-projects-linux-x64.zip").touch()
        self.assert_refused("wrong asset inventory.*ck-projects-linux-x64.zip", digest=digest)


class ReleaseWorkflow(unittest.TestCase):
    """The release workflow's choice between building and reusing a candidate.

    The steps' own shell scripts run here, because a manual rehearsal never
    reaches the tag-only path.
    """

    ROOT = Path(assets.__file__).resolve().parents[2]
    TEXT = (ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
    CANDIDATE_JOBS = (
        "Verify release version and source",
        "Build darwin-arm64", "Build darwin-x64", "Build linux-x64", "Build linux-arm64",
        "Build windows-x64", "Build windows-arm64",
        "Test windows-arm64 (1/3)", "Test windows-arm64 (2/3)", "Test windows-arm64 (3/3)",
        "Verify notarized darwin-arm64 app starts on macOS 15",
        "Verify notarized darwin-x64 app starts on macOS 15",
        "Verify all assets and generate the release manifest",
    )

    def job(self, name):
        found = re.findall(rf"^  {name}:\n((?:(?:    .*)?\n)+)", self.TEXT, re.M)
        self.assertEqual(len(found), 1, name)
        return found[0]

    def job_condition(self, name):
        found = re.findall(r"^    if: (.*)$", self.job(name), re.M)
        self.assertEqual(len(found), 1, name)
        return found[0]

    def step(self, job, name):
        found = [step for step in re.split(r"^      - ", self.job(job), flags=re.M)
                 if step.startswith(f"name: {name}\n")]
        self.assertEqual(len(found), 1, name)
        return found[0]

    def script(self, job, name):
        return textwrap.dedent(self.step(job, name).split("        run: |\n", 1)[1])

    def run_script(self, script, cwd, env):
        # GitHub runs `shell: bash` steps with these options.
        return subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", script],
                              cwd=cwd, env={**os.environ, **env}, capture_output=True, text=True)

    def test_workflow_parses_and_offers_the_candidate_inputs(self):
        try:
            import yaml
        except ImportError:
            self.assertNotIn("\t", self.TEXT)
        else:
            workflow = yaml.safe_load(self.TEXT)
            self.assertEqual(
                set(workflow["jobs"]),
                {"verify", "build", "test-windows-arm64", "verify-macos-15", "assemble", "publish"},
            )
            # YAML 1.1 reads the bare key `on` as true.
            inputs = workflow[True]["workflow_dispatch"]["inputs"]
            self.assertEqual(set(inputs), {"candidate_run_id", "candidate_checksums_sha256"})
            for settings in inputs.values():
                self.assertEqual((settings["type"], settings["required"]), ("string", False))
            self.assertEqual(workflow["jobs"]["assemble"]["permissions"], {"contents": "read", "actions": "read"})
        for key in ("candidate_run_id", "candidate_checksums_sha256"):
            self.assertIn(f"      {key}: ${{{{ steps.candidate.outputs.{key} }}}}\n", self.job("verify"))
        self.assertIn(
            "      darwin_x64_notices_sha256: ${{ steps.darwin_x64_notices.outputs.sha256 }}\n",
            self.job("verify"),
        )

    def test_darwin_x64_notices_are_built_in_verify_and_verified_in_build(self):
        generate = self.step("verify", "Generate darwin-x64 license texts on Linux")
        self.assertIn("if: steps.candidate.outputs.candidate_run_id == ''\n", generate)
        self.assertIn("third_party_notices.py generate --target x86_64-apple-darwin", generate)

        collect = self.step("build", "Collect the license texts for the archive")
        self.assertIn("if: matrix.target != 'darwin-x64'\n", collect)
        download = self.step("build", "Download darwin-x64 license texts")
        self.assertIn("if: matrix.target == 'darwin-x64'\n", download)
        self.assertIn("name: darwin-x64-notices\n", download)
        check = self.step("build", "Verify darwin-x64 license texts checksum")
        self.assertIn("if: matrix.target == 'darwin-x64'\n", check)
        self.assertIn("needs.verify.outputs.darwin_x64_notices_sha256", check)
        self.assertIn("shasum -a 256 -c -", check)

    def test_windows_arm64_tests_run_sharded_in_parallel_with_build(self):
        inline_test = self.step("build", "Test natively on ARM64")
        self.assertIn("if: matrix.target == 'linux-arm64'\n", inline_test)
        self.assertNotIn("windows-arm64", inline_test)

        arm_job = self.job("test-windows-arm64")
        self.assertIn("runs-on: windows-11-arm\n", arm_job)
        self.assertIn("shard: [1, 2, 3]\n", arm_job)
        self.assertIn("taiki-e/install-action@nextest\n", arm_job)
        shard_step = self.step("test-windows-arm64", "Test natively on ARM64 (shard)")
        self.assertIn(
            "cargo nextest run --workspace --locked --no-fail-fast --partition hash:${{ matrix.shard }}/${{ matrix.shards }}",
            shard_step,
        )

    @unittest.skipUnless(shutil.which("bash") and shutil.which("git") and shutil.which("jq"), "needs bash, git and jq")
    def test_publish_ci_gate_requires_all_eight_ci_jobs_and_matching_steps(self):
        script = self.script("verify", "Require a core floor and green push CI for a publishable tag")
        script = script.replace("scripts/release/assets.py", f"'{assets.__file__}'")
        expected_steps = {
            "Test (ubuntu)": "Test",
            "Native (macos-latest)": "Test",
            "Native (macos-15-intel 1/3)": "Test (shard)",
            "Native (macos-15-intel 2/3)": "Test (shard)",
            "Native (macos-15-intel 3/3)": "Test (shard)",
            "Native (windows-latest 1/3)": "Test (shard)",
            "Native (windows-latest 2/3)": "Test (shard)",
            "Native (windows-latest 3/3)": "Test (shard)",
        }

        def run_with(jobs):
            with tempfile.TemporaryDirectory() as tmp:
                repo = Path(tmp) / "repo"
                repo.mkdir()

                def git(*args):
                    return subprocess.run(
                        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false",
                         *args],
                        cwd=repo, check=True, capture_output=True, text=True).stdout.strip()

                git("init", "-q")
                git("commit", "-q", "--allow-empty", "-m", "release")
                revision = git("rev-parse", "HEAD")
                git("update-ref", "refs/remotes/origin/release/0.1.188", revision)
                run_payload = {
                    "status": "completed", "conclusion": "success", "event": "push",
                    "headBranch": "release/0.1.188", "headSha": revision,
                    "jobs": [
                        {"name": name, "status": "completed", "conclusion": "success",
                         "steps": [{"name": step_name, "conclusion": "success"}]}
                        for name, step_name in jobs.items()
                    ],
                }
                gh = Path(tmp) / "gh"
                gh.write_text(
                    "#!/bin/sh\n"
                    "if [ \"$1\" = run ] && [ \"$2\" = list ]; then printf '77\\n'; exit 0; fi\n"
                    "printf '%s' \"$FAKE_RUN\"\n",
                    encoding="utf-8",
                )
                gh.chmod(0o755)
                return self.run_script(script, repo, {
                    "PATH": f"{tmp}{os.pathsep}{os.environ['PATH']}",
                    "FAKE_RUN": json.dumps(run_payload),
                    "ENTORHINAL_REQUIRES_CORE": "0.25.37",
                    "GITHUB_REPOSITORY": "o/r",
                    "REVISION": revision,
                    "RELEASE_VERSION": "0.1.188",
                })

        accepted = run_with(expected_steps)
        self.assertEqual(accepted.returncode, 0, accepted.stdout + accepted.stderr)
        missing_shard = dict(expected_steps)
        del missing_shard["Native (macos-15-intel 3/3)"]
        self.assertEqual(run_with(missing_shard).returncode, 1)
        wrong_step = dict(expected_steps)
        wrong_step["Native (windows-latest 1/3)"] = "Test (Windows shard)"
        self.assertEqual(run_with(wrong_step).returncode, 1)

    def test_a_candidate_replaces_the_builds_but_still_publishes(self):
        for job in ("build", "test-windows-arm64", "verify-macos-15"):
            self.assertEqual(self.job_condition(job), "needs.verify.outputs.candidate_run_id == ''")
        self.assertEqual(
            self.job_condition("assemble"),
            "${{ !failure() && !cancelled() && needs.verify.result == 'success' && "
            "(needs.verify.outputs.candidate_run_id != '' || "
            "(needs.build.result == 'success' && needs.verify-macos-15.result == 'success' && "
            "needs.test-windows-arm64.result == 'success')) }}")
        # Without a status function, GitHub skips a job when any job earlier in
        # its needs chain was skipped, as the builds are for a reused candidate.
        self.assertEqual(
            self.job_condition("publish"),
            "${{ !failure() && !cancelled() && needs.verify.result == 'success' && "
            "needs.assemble.result == 'success' && github.event_name == 'push' && github.ref_type == 'tag' }}")

        built = self.step("assemble", "Verify inventory, checksums and manifest inputs")
        self.assertIn("if: needs.verify.outputs.candidate_run_id == ''\n", built)
        self.assertIn("assets.py assemble built-assets release-assets", built)
        reused = self.step("assemble", "Download and verify the candidate's exact release files")
        self.assertIn("if: needs.verify.outputs.candidate_run_id != ''\n", reused)
        self.assertIn("assets.py verify-candidate candidate-assets release-assets", reused)
        self.assertIn('--expected-digest "$CANDIDATE_CHECKSUMS_SHA256"', reused)

    def read_candidate(self, root, env):
        output = root / "output"
        output.write_text("", encoding="utf-8")
        script = self.script("verify", "Read the optional candidate run and digest")
        script = script.replace("scripts/release/assets.py", f"'{assets.__file__}'")
        result = self.run_script(script, root, {
            "GITHUB_OUTPUT": str(output), "INPUT_RUN_ID": "", "INPUT_CHECKSUMS_SHA256": "", **env})
        return result, output.read_text(encoding="utf-8")

    @unittest.skipUnless(shutil.which("bash") and shutil.which("git"), "needs bash and git")
    def test_tag_annotation_survives_a_checkout_that_dropped_it(self):
        digest = "c" * 64
        spec = f"candidate_run_id=42\ncandidate_checksums_sha256={digest}\n"
        cases = (
            (["-a", "-m", f"Release\n\n{spec}"], 0, spec),
            (["-a", "-m", "Release"], 0, "candidate_run_id=\ncandidate_checksums_sha256=\n"),
            ([], 0, ""),
            (["-a", "-m", "candidate_run_id=42"], 1, ""),
        )
        for options, status, expected in cases:
            with self.subTest(options=options), tempfile.TemporaryDirectory() as tmp:
                origin, clone = Path(tmp) / "origin", Path(tmp) / "clone"

                def git(*args, cwd=origin):
                    return subprocess.run(
                        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false",
                         "-c", "tag.gpgsign=false", *map(str, args)],
                        cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()

                origin.mkdir()
                git("init", "-q")
                git("commit", "-q", "--allow-empty", "-m", "first")
                revision = git("rev-parse", "HEAD")
                git("tag", "v1", *options)
                git("clone", "-q", origin, clone, cwd=tmp)
                # actions/checkout v5 leaves the local tag like this.
                git("update-ref", "refs/tags/v1", revision, cwd=clone)
                env = {"GITHUB_EVENT_NAME": "push", "GITHUB_REF_NAME": "v1", "REVISION": revision}
                result, output = self.read_candidate(clone, env)
                self.assertEqual((result.returncode, output), (status, expected), result.stderr)

                git("commit", "-q", "--allow-empty", "-m", "second")
                git("tag", "-f", "v1", *options)
                result, output = self.read_candidate(clone, env)
                self.assertEqual((result.returncode, output), (1, ""))
                self.assertIn("no longer refers to", result.stdout)

    @unittest.skipUnless(shutil.which("bash"), "needs bash")
    def test_manual_inputs_are_optional_but_must_be_complete(self):
        digest = "d" * 64
        for run_id, checksums, status, expected in (
            ("", "", 0, ""),
            ("42", digest, 0, f"candidate_run_id=42\ncandidate_checksums_sha256={digest}\n"),
            ("42", "", 1, ""),
            ("", digest, 1, ""),
            ("x", digest, 1, ""),
        ):
            with self.subTest(run_id=run_id, checksums=checksums), tempfile.TemporaryDirectory() as tmp:
                result, output = self.read_candidate(Path(tmp), {
                    "GITHUB_EVENT_NAME": "workflow_dispatch", "INPUT_RUN_ID": run_id,
                    "INPUT_CHECKSUMS_SHA256": checksums, "REVISION": REVISION})
                self.assertEqual((result.returncode, output), (status, expected), result.stderr)

    @unittest.skipUnless(shutil.which("bash") and shutil.which("jq"), "needs bash and jq")
    def test_candidate_run_must_be_a_complete_manual_build_of_the_revision(self):
        script = self.script("verify", "Require a complete successful candidate run of this commit")

        def run_with(changed_jobs=None, **changes):
            jobs = {name: "success" for name in self.CANDIDATE_JOBS}
            # A manual run never publishes, so this job is always skipped.
            jobs["Verify uploaded draft and publish release"] = "skipped"
            jobs.update(changed_jobs or {})
            run = {
                "workflowName": "Release", "event": "workflow_dispatch", "headSha": REVISION,
                "status": "completed", "conclusion": "success",
                "jobs": [{"name": name, "conclusion": value} for name, value in jobs.items() if value],
                **changes,
            }
            with tempfile.TemporaryDirectory() as tmp:
                gh = Path(tmp) / "gh"
                gh.write_text("#!/bin/sh\nprintf '%s' \"$FAKE_RUN\"\n", encoding="utf-8")
                gh.chmod(0o755)
                return self.run_script(script, tmp, {
                    "PATH": f"{tmp}{os.pathsep}{os.environ['PATH']}", "FAKE_RUN": json.dumps(run),
                    "CANDIDATE_RUN_ID": "42", "GITHUB_REPOSITORY": "o/r", "REVISION": REVISION})

        accepted = run_with()
        self.assertEqual(accepted.returncode, 0, accepted.stdout + accepted.stderr)
        refused = [
            {"workflowName": "CI"}, {"event": "push"}, {"headSha": "b" * 40},
            {"status": "in_progress"}, {"conclusion": "failure"}, {"jobs": []},
        ]
        refused += [{"changed_jobs": {name: value}} for name in self.CANDIDATE_JOBS for value in ("skipped", None)]
        for changes in refused:
            with self.subTest(changes=changes):
                result = run_with(**changes)
                self.assertEqual(result.returncode, 1)
                self.assertIn("::error::run 42 is not a successful manual Release run", result.stdout)


if __name__ == "__main__":
    unittest.main()
