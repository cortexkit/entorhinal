# Recorded catalog packages v1

These samples embed the real `catalog.installed {}` management reply on a
reserved app route. `empty.json` uses a fresh store. `mixed.json` contains an
agent-only flow and a memory profile used by two live agents and two projects.
Pins of a retired and a merged agent still exist in the fixture store but do
not appear in the reply. A missing `publisher.first_party` means the store
has no matching certification; consumers must treat it as not first-party.

The fixture uses fixed identities and seeds the recorded pins and project
packs directly through the store. No registry requests or downloaded packages
are needed: “installed” means recorded, not cached on disk.

From the repository root, generate and verify the samples with serialized Cargo
commands:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_installed_records_match_published_files
cargo test --workspace --all-targets --locked -- catalog_installed_records_match_published_files
cargo test --workspace --all-targets --locked -- test_vector_sha256sums_match_samples
```

The first run writes the samples and `SHA256SUMS`. The second compares the real
handler replies byte for byte. The third verifies the published hashes.
