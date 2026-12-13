# Compact catalog install reviews

`compact-flow.json` captures the real `catalog.install_target_set` handler:
an initial keeper review, Approve returning `review_changed` after keeper
2.0.0 appears, and reviews with extra access rows, template parameters, two
checked flows, and an oversize flow whose structured entry is omitted. The
consumer replies are Basal's recorded `catalog_consumer.check` answers,
vendored byte-identical under
`crates/entorhinal-module/tests/fixtures/catalog-flow-view-v1/` from basal
tag `catalog-flow-view-v1` at commit `8dee1fd2` (provenance in `SOURCE.txt`
there); the test feeds each reply verbatim as the fake consumer's reply and
pins every section `value` to the recorded `card_section`.

The keeper cases install `@cortexkit/flow-memory-keeper-list` without naming
a version: the initial review resolves 1.0.0, and approving after 2.0.0 is
served returns `review_changed`. Keeper reviews carry `first_party: true`
under the test trust root. The two-flows review covers two packages, so its
section has no structured `flow`; the oversize review's flow entry exceeds
16 KiB, so the consumer omits the whole entry and the section has no `flow`
either.

The test normalizes randomly assigned review IDs, not the review digests.
Run `catalog_install_compact_flow_review_vectors` to compare the capture with
the handler. To regenerate from the worktree root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_install_compact_flow_review_vectors
(cd test-vectors/catalog-install-review-v1 && shasum -a 256 README.md *.json > SHA256SUMS)
```
