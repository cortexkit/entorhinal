"""Unit tests for release path remapping and the binary path-leak check.

Run from the repository root with:
    python3 -m unittest discover -s scripts/release -v
"""

import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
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
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            archive_path = root / f"{BINARY}-darwin-arm64.zip"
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
                    "target": "darwin-arm64",
                    "version": VERSION,
                    "revision": REVISION,
                })()
                assets.verify_target(args)
            self.assertTrue(archive_path.with_suffix(".zip.sha256").is_file())

    def test_macos_app_zip_refuses_bare_binary_or_extra_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            bare = Path(tmp) / "bare.zip"
            self.write_app_zip(bare, [
                (BINARY, b"bin", stat.S_IFREG | 0o755),
                ("THIRD-PARTY-NOTICES.md", b"notices", stat.S_IFREG | 0o644),
            ])
            with ZipFile(bare) as archive:
                with self.assertRaisesRegex(ValueError, "unexpected or empty entry"):
                    assets.archive_member(archive, "darwin-arm64")

            missing_plist = Path(tmp) / "missing.zip"
            self.write_app_zip(missing_plist, [
                (f"CortexKit.app/Contents/MacOS/{BINARY}", b"bin", stat.S_IFREG | 0o755),
                ("CortexKit.app/Contents/Resources/CortexKit.icns", b"icns", stat.S_IFREG | 0o644),
                ("CortexKit.app/Contents/Resources/THIRD-PARTY-NOTICES.md", b"notices", stat.S_IFREG | 0o644),
                ("CortexKit.app/Contents/_CodeSignature/CodeResources", b"sig", stat.S_IFREG | 0o644),
            ])
            with ZipFile(missing_plist) as archive:
                with self.assertRaisesRegex(ValueError, "missing required app files"):
                    assets.archive_member(archive, "darwin-arm64")


if __name__ == "__main__":
    unittest.main()
