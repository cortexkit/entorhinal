# Recorded catalog packages v1

These samples embed the real `catalog.installed {}` management reply on a
reserved app route. `empty.json` uses a fresh store. `mixed.json` contains a
flow used by two live agents, a project memory profile used by two projects,
and a locked base profile used by this computer. The handler emits sorted,
deduplicated IDs, ignores departed computers and omits kind-default uses.
`r4.json` also shows the publisher badge when the certified package matches
the exact locked identity. A missing `publisher.first_party` means the store
has no matching certification; consumers must treat it as not first-party.

The fixture uses fixed identities and seeds the install lock and use index.
No registry requests or downloaded packages are needed: “installed” means
in the target lock, not cached on disk or active on this computer.

From the repository root, generate and verify the samples with serialized Cargo
commands:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_installed_records_match_published_files
cargo test --workspace --all-targets --locked -- catalog_installed_records_match_published_files
cargo test --workspace --all-targets --locked -- test_vector_sha256sums_match_samples
```

The first run writes the samples and `SHA256SUMS`. The second compares the real
handler replies byte for byte. The third verifies the published hashes.
