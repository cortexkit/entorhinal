# Installed catalog packages v1

These samples embed the real `catalog.installed {}` management reply on a
reserved app route. `empty.json` uses a fresh store. `mixed.json` contains a
flow used by two live agents, a project memory profile used by two projects,
and a locked base profile used by this computer. The handler emits sorted,
deduplicated IDs, ignores departed computers and omits kind-default uses.
`r4.json` also shows the publisher badge when the certified package matches
the exact locked identity. A missing `publisher.first_party` means the store
has no matching certification; consumers must treat it as not first-party.

`readiness.json` records a pin with no local generation, a fresh install waiting
on one consumer, a pinned update being prepared (no acknowledgements yet), an
update ready while the old archive is still active, an unrelated package added
to a ready generation, an active persona with a skipped flow, and a pending
removal. `watch.json` records the initial cursor, a ready generation notice and
a notice for a `used_by` change. The historical `empty.json`, `mixed.json` and
`r4.json` keep their original bytes; the latter two comparisons omit the newly
added readiness fields.

`memory-profiles.json` records the same inventory on the local app route and a
daemon-stamped paired phone route. It shows a project pack that serves one
domain and declares it in `default_for`, a base pack with no `serves` in its
manifest, an agent pack with explicit `serves: []`, and a pack whose exact
manifest is missing even though a later version is held. Only rows with a
verified local manifest include `memory_profile`, with the manifest's role,
`serves`, `default_for` and summary.

`titles.json` records the paired app and phone inventory with a titled flow, a flow
whose installed version's manifest has no title, and one whose manifest isn't available on this computer
even though a later version's titled manifest is held.

`prefrontal.json` records the same inventory on the `reserved:prefrontal` route that
Prefrontal reads on its configuration page. The install lock holds an active flow
and an active persona on this computer, plus a flow update still waiting on its
consumers (with `waiting_for`); the second record shows the same read after the
waiting update activates. Prefrontal counts only rows with `here: "active"`. It
reuses the readiness fixture setup.

The fixture uses fixed identities and writes the local lock, generation, use
index and local manifest blobs. No registry requests or downloaded packages are
needed.

From the repository root, generate and verify the samples with serialized Cargo
commands:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_installed_records_match_published_files
cargo test --workspace --all-targets --locked -- catalog_installed_records_match_published_files
cargo test --workspace --all-targets --locked -- test_vector_sha256sums_match_samples
```

The first run writes the samples and `SHA256SUMS`. The second compares the real
handler replies byte for byte. The third verifies the published hashes.
