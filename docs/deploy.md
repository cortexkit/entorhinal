# GitHub releases

The [Release workflow](../.github/workflows/release.yml) uses
[`scripts/release-build.sh`](../scripts/release-build.sh) to build `ck-entorhinal`
from a clean checkout. It publishes one ZIP and one SHA-256 sidecar for each of
`darwin-arm64`, `darwin-x64`, `linux-x64`, `linux-arm64`, `windows-x64`, and
`windows-arm64`, plus `module-entorhinal.md` (with its SHA-256 sidecar) and
`release-manifest.json` for `ck setup`. On Linux and Windows, the ZIP holds
only `ck-entorhinal` (or `ck-entorhinal.exe` on Windows) and
`THIRD-PARTY-NOTICES.md`. On macOS, the ZIP holds the signed and notarized
`CortexKit.app` bundle containing `ck-entorhinal` and `THIRD-PARTY-NOTICES.md`.
Placement creates the `ck-projects`,
`ck-workspaces`, `ck-agents`, `ck-roles`, and `ck-packages` links from the
`cli_faces` list printed by `ck-entorhinal --manifest`.

[`scripts/release/third_party_notices.py`](../scripts/release/third_party_notices.py)
writes `THIRD-PARTY-NOTICES.md` for each target with the notices step shared by
CortexKit releases, and checks the copy in the finished ZIP. List any bundled
part that is not a Cargo dependency in `licenses/components.json`.

`release-manifest.json` declares the format number of `store.db` under `stores`.
`scripts/release/assets.py` reads it from `MIGRATIONS` in `entorhinal-core`.

On macOS, the workflow packages `ck-entorhinal` in `CortexKit.app`, signs it
with Developer ID, the hardened runtime, and the identifier
`io.cortexkit.entorhinal` (with no entitlements), verifies that it links only
macOS system libraries, and notarizes the ZIP before checking the packaged
binary on macOS 15 and recording the ZIP checksum.

Every target is built and tested natively. For `darwin-arm64`, `darwin-x64`,
`linux-x64`, and `windows-x64`, publishing requires green push CI on the tagged
commit, including both macOS runners and all three Windows x64 shards. The
release workflow runs the full
locked suite on `ubuntu-24.04-arm` and `windows-11-arm` before building the
respective `linux-arm64` and `windows-arm64` archives.

Set the `entorhinal-module` crate version on `release/<version>`, wait for push
CI to pass, and tag that exact commit `v<version>`. A tag with the new version
will not match the crate version on `main`. Publishing also requires
`ENTORHINAL_REQUIRES_CORE` to be set in the workflow to the confirmed minimum
public core version. The workflow uploads to a draft and publishes only after
downloading and comparing every asset.
A manual dispatch rehearses the build, signing, and verification without
writing to GitHub Releases, even if the core floor is still unset.
