"""Write or check the third-party license texts in an Entorhinal release archive.

    python3 third_party_notices.py generate --target <rust triple> --output <file>
    python3 third_party_notices.py check --target <rust triple> --archive <zip>

The release step that all CortexKit programs share does the work. It lives in
.github/actions/third-party-notices in github.com/cortexkit/commons. This script
fetches the step at PIN and runs it with Entorhinal's inputs, so that GitHub and
a build by hand use the same reviewed version. It needs Python 3.11 or newer and
network access. On Linux it needs the rust-src toolchain component (the build
job installs it) and the Zig that linked the program on PATH, because the notices
also cover Rust's standard library and the libraries that Zig links into it.

Parts of the program that Cargo doesn't know about are listed in
licenses/components.json.
"""

import argparse
import os
from pathlib import Path
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[2]
# A full commit hash rather than a branch or tag, so the step that decides what
# our releases say about other people's licenses can't change without a review here.
PIN = "515876ab5958063bb4d0a41f7d2fa00908c88d6e"
STEP = ".github/actions/third-party-notices"
REPOSITORY = "https://github.com/cortexkit/commons"
MANIFEST = "crates/entorhinal-module/Cargo.toml"
PROGRAM_NAME = "Fonsos and Projects"
# The glibc version scripts/release-build.sh gives cargo-zigbuild. Zig links
# different glibc start-up code for different versions, so the notices need it.
ZIG_GLIBC = "2.28"


class NoticesError(Exception):
    pass


def git(directory, *args):
    # Windows checkouts may convert line endings, which would change license
    # texts that the step compares by checksum.
    command = ["git", "-c", "core.autocrlf=false", "-c", "core.eol=lf", "-C", str(directory), *args]
    # Nothing here needs another protocol, so a changed URL can't run a remote helper.
    env = {**os.environ, "GIT_ALLOW_PROTOCOL": "file:https"}
    return subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True, env=env).stdout.strip()


def fetch_step(directory):
    """Check out only the pinned step. The source may be a local clone when there is no network."""
    source = os.environ.get("CORTEXKIT_COMMONS_REPOSITORY") or REPOSITORY
    git(directory, "init", "--quiet")
    git(directory, "fetch", "--quiet", "--depth", "1", source, PIN)
    if git(directory, "rev-parse", "FETCH_HEAD") != PIN:
        raise NoticesError(f"{source} did not deliver commit {PIN}")
    git(directory, "checkout", "--quiet", PIN, "--", STEP)
    return directory / STEP


def step_target(target):
    """The step's arguments for a Rust target. Zig links the Linux programs, so its libraries count too."""
    if target.endswith("-linux-gnu"):
        return ["--target", f"{target}.{ZIG_GLIBC}", "--linker", "zig"]
    return ["--target", target]


def step_arguments(args):
    arguments = [args.mode, "--manifest-paths", MANIFEST, *step_target(args.target),
                 "--program-name", PROGRAM_NAME]
    # The step runs from the repository root, so a path relative to the
    # caller's folder has to be resolved first.
    if args.mode == "generate":
        return [*arguments, "--output", str(args.output.absolute())]
    return [*arguments, "--archive", str(args.archive.absolute())]


def run(args):
    with tempfile.TemporaryDirectory(prefix="entorhinal-notices-", ignore_cleanup_errors=True) as scratch:
        step = fetch_step(Path(scratch))
        subprocess.run([sys.executable, "-B", str(step / "notices.py"), *step_arguments(args)],
                       cwd=ROOT, check=True)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    modes = parser.add_subparsers(dest="mode", required=True)
    generate = modes.add_parser("generate")
    generate.add_argument("--target", required=True, help="Rust target triple of the program")
    generate.add_argument("--output", required=True, type=Path)
    check = modes.add_parser("check")
    check.add_argument("--target", required=True, help="Rust target triple of the program")
    check.add_argument("--archive", required=True, type=Path)
    return parser.parse_args(argv)


def main():
    args = parse_args()
    try:
        run(args)
    except subprocess.CalledProcessError as error:
        # The failed program has already printed what went wrong.
        name = Path(error.cmd[0]).name
        sys.exit(f"third-party notices: {name} failed with exit code {error.returncode}")
    except (NoticesError, OSError) as error:
        sys.exit(f"third-party notices: {error}")


if __name__ == "__main__":
    main()
