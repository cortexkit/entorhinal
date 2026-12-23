#!/usr/bin/env python3
"""Compiler flags that keep build-machine paths out of release binaries.

Panic locations, assertion messages and debug records can carry absolute source
paths. These helpers produce flags that rename the checkout, Cargo's home and
the Rust sysroot, plus the Windows C flags needed by aws-lc-sys and other crates
built with a C compiler.

    remap_paths.py rustflags <root> <cargo-home> <sysroot>
    remap_paths.py cflags <target> <windows-cargo-home>
    remap_paths.py aws-lc-cflags <target> <windows-aws-lc-sys-manifest-dir>

Each command prints one line of flags. Paths passed to `cflags` and
`aws-lc-cflags` must already be Windows paths (for example from `cygpath -w`).
"""

import os
import re
import sys


def short_path(path: str) -> str:
    """Return the 8.3 short form of a Windows path when Windows provides one."""
    if os.name != "nt" or not path:
        return path
    import ctypes

    size = ctypes.windll.kernel32.GetShortPathNameW(path, None, 0)
    if not size:
        return path
    buffer = ctypes.create_unicode_buffer(size)
    ctypes.windll.kernel32.GetShortPathNameW(path, buffer, size)
    return buffer.value or path


def _strip_trailing_separators(path: str) -> str:
    stripped = path.rstrip("/\\")
    # Keep a bare root such as "/" intact; callers pass real build folders.
    return stripped or path


def path_spellings(folder: str, *, short=short_path, is_windows=None) -> list:
    """Return distinct spellings a compiler may use for one directory.

    On Windows a path can appear with backslashes or forward slashes, and in its
    long or 8.3 short form (aws-lc-sys passes 8.3 paths to the C compiler).
    """
    if is_windows is None:
        is_windows = os.name == "nt"
    looks_windows = bool(re.match(r"^[A-Za-z]:[\\/]", folder)) or folder.startswith("\\\\")
    bases = [folder] if looks_windows else [folder, os.path.abspath(folder), os.path.realpath(folder)]
    spellings = []
    for candidate in bases:
        candidate = _strip_trailing_separators(candidate)
        variants = [candidate]
        if is_windows:
            variants.append(short(candidate))
        for value in variants:
            value = _strip_trailing_separators(value)
            forms = [value, value.replace("\\", "/")] if is_windows else [value]
            for form in forms:
                if form and form not in spellings:
                    spellings.append(form)
    return spellings


def rust_remap_flags(root: str, cargo_home: str, sysroot: str, *, short=short_path, is_windows=None) -> list:
    """Return --remap-path-prefix flags for rustc.

    rustc applies the LAST matching --remap-path-prefix, so shorter (broader)
    prefixes must come first and any nested folder later in the list.
    """
    replacements = {}
    for folder, replacement in (
        (sysroot, "/rust"),
        (cargo_home, "/cargo"),
        (root, "/entorhinal"),
    ):
        for spelling in path_spellings(folder, short=short, is_windows=is_windows):
            replacements[spelling] = replacement
    ordered = sorted(replacements, key=lambda path: (len(path), path))
    return [f"--remap-path-prefix={path}={replacements[path]}" for path in ordered]


def c_macro_flags(target: str, cargo_home_win: str, *, short=short_path) -> str:
    """Return CFLAGS for Windows builds of C dependencies such as ring.

    On ARM64 the C compilers are clang-cl (aws-lc-sys) and clang (ring); both
    accept `-Xclang -fmacro-prefix-map=<prefix>=` and cc splits that pair on
    whitespace. On x64 they use MSVC cl.exe, where `-d1trimfile:<prefix>` trims
    `__FILE__` prefixes. Keep one -d1trimfile flag in CFLAGS so cl.exe never emits
    warning D9025 for overriding an earlier -d1trimfile option.
    """
    win = _strip_trailing_separators(cargo_home_win.replace("/", "\\"))
    if target.startswith("aarch64-"):
        spellings = []
        for value in (win, short(win)):
            value = _strip_trailing_separators(value)
            for prefix in (value, value.replace("\\", "/")):
                if prefix not in spellings:
                    spellings.append(prefix)
        return " ".join(f"-Xclang -fmacro-prefix-map={prefix}=" for prefix in spellings)
    # x64 MSVC cl.exe uses backslash paths for __FILE__.
    return f"-d1trimfile:{win}"


def aws_lc_cflags(target: str, manifest_dir_win: str, *, short=short_path, is_windows=None) -> str:
    """Return AWS_LC_SYS_CFLAGS covering aws-lc-sys's own C sources and headers.

    aws-lc-sys replaces its CFLAGS with AWS_LC_SYS_CFLAGS when that variable is
    set. On Windows it converts its source folder to an 8.3 short path whose last
    component looks like `AWS-LC~1.0`; trimming or mapping only CARGO_HOME leaves
    `AWS-LC~` (and sometimes `C:\\Users\\`) in `__FILE__`. Mapping or trimming the
    whole aws-lc-sys folder removes those names along with the prefix.
    """
    if is_windows is None:
        is_windows = True
    if target.startswith("aarch64-"):
        spellings = path_spellings(manifest_dir_win, short=short, is_windows=is_windows)
        flags = []
        for prefix in sorted(spellings, key=lambda value: (len(value), value)):
            flags.append(f"-Xclang -fmacro-prefix-map={prefix}=/aws-lc")
        return " ".join(flags)
    # cl.exe takes a single effective -d1trimfile (the last one on its command
    # line). aws-lc-sys always passes its 8.3 source folder to cl.exe on Windows.
    short_win = _strip_trailing_separators(short(manifest_dir_win).replace("/", "\\"))
    return f"-d1trimfile:{short_win}"


def main(argv=None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    sys.stdout.reconfigure(encoding="utf-8", newline="\n")
    if len(args) == 4 and args[0] == "rustflags":
        root, cargo_home, sysroot = args[1:]
        flags = rust_remap_flags(root, cargo_home, sysroot)
        for flag in flags:
            if any(ch.isspace() for ch in flag):
                raise SystemExit(f"remap_paths.py: build path contains whitespace: {flag}")
        print(" ".join(flags))
        return 0
    if len(args) == 3 and args[0] == "cflags":
        print(c_macro_flags(args[1], args[2]))
        return 0
    if len(args) == 3 and args[0] == "aws-lc-cflags":
        print(aws_lc_cflags(args[1], args[2]))
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
