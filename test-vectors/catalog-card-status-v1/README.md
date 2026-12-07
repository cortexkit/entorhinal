# Catalog install card status v1

`records.json` captures exact `catalog.card_status` replies from the management
handler on a `reserved:basal` route: pending, declined, approved with consumer
facts, and unknown. The requests use opaque test card ids. The local fixture
installs the loopback registry's `@example/hello-flow@1.0.0` and uses the
consumer facts and answer time from the vendored `ck-catalog-v1/card-proof.json`.
The unknown id has no local card; its reply is only `{"state":"unknown"}`
inside the result envelope. Pending omits `answered_at_ms`.

`reviews.json` captures pending, approved and expired app review proofs on a
`reserved:prefrontal` route. The review ids are replaced with fixed, valid-shaped
ids. The approved reply carries the stored picks digest and selections;
`reserved:basal` sees the same facts but not the picks digest or selections.

To regenerate these handler samples from the repository root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_card_proof_served_vectors_match_published_files
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_app_install_review_picks_presence_and_status_vectors
(cd test-vectors/catalog-card-status-v1 && shasum -a 256 README.md *.json > SHA256SUMS)
```

Without the environment variable, the test compares the exact bytes. It also
checks that an unanswered Cingulate card expires without an answer time, as in
the `card_status_expired` case in the vendored `ck-catalog-v1/card-proof.json`.
