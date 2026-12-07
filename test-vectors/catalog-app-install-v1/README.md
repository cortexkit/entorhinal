# Catalog app install v1 served samples

`records.json` contains management requests and replies captured by
`catalog_app_install_records_match_published_files` through Entorhinal's served
handler. The fixture uses signed registry records and archives, a test-pinned
CortexKit root, and a stand-in operator confirmation service.

The records cover a first-party install and replay, a third-party trust refusal,
operator-confirmed publisher trust and replay, an install after trust, and
the refusal for a flow-scoped caller. The former `needs_card` refusal is no
longer served; `review.json` shows the review now returned instead.
`review-basal.json` includes the flow wording from Basal's recorded single-flow
`flow.card_preview` reply (`test-vectors/catalog-card-v1/preview-single.json` in
Basal). `review-picks.json` records a review with the vendored prefrontal picks.
The successful trust replies replace only the randomly assigned grant ID with
`pg_<generated>`; the test verifies the exact same actual ID on replay.

The other files record approval and install, a changed review, expiry, an
invalid selection, and a presence-required approval whose daemon prompt is
declined. The fixture verifies the separate confirmation operation and replaces
random review ids with fixed, valid-shaped ids in the published samples.

To regenerate the samples from the worktree root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_app_install
(cd test-vectors/catalog-app-install-v1 && shasum -a 256 README.md *.json > SHA256SUMS)
```
