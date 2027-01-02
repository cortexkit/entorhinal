# Themes on one computer

These are requests and replies served by Fonsos and Projects on a local
Direct route, using synthetic signed releases and a fake Catalog service.
Each `request` is the `params` object for the operation named by `op`. A
successful `reply` has `result`; a refusal shows the handler's `code`,
`message`, and `detail`, including any person-facing causes.

- `finding.json` pages through the Catalog, skips an unreadable row, and
  distinguishes the listed version from a more recent unlisted version.
- `download.json` checks previews by hash and keeps the previous theme whole
  when its replacement cannot be proved.
- `disk-full.json` records the person-facing refusal for a simulated SQLite
  disk-full error while saving an installation.
- `status.json` shows an installed withdrawal, an unreachable registry, a
  signed revocation or tombstone, reads of removed themes, and refusal of a
  stale signed status even after forgetting the removed installation.
- `update.json` shows the old row, an offered update, and reads after a
  replacement. A request pinned to the old file hash gets `theme_changed`.
- `cleanup.json` shows local removal and the missing file that follows.
- `publishing.json` shows waiting, listed and refused versions for a locally
  published theme, and refusal of a paired app.
- `optional-metadata.json` shows fork and pattern metadata from a fake service
  row and from a verified installation. Invalid optional metadata is left out
  without skipping an otherwise usable row.

The upstream public HTTP replies are frozen separately under
`crates/entorhinal-module/tests/fixtures/catalog-themes-v1-pretag/`.
To regenerate these module replies from the repository root, run
`ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- theme_`.
Without the environment variable, the tests compare the served bytes with
these files. In this directory, verify with `shasum -a 256 -c SHA256SUMS`.
