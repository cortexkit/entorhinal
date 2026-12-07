# Catalog app install v1 served samples

`records.json` contains management requests and replies captured by
`catalog_app_install_records_match_published_files` through Entorhinal's served
handler. The fixture uses signed registry records and archives, a test-pinned
CortexKit root, and a stand-in operator confirmation service.

The records cover a first-party install and replay, a third-party trust refusal,
operator-confirmed publisher trust and replay, an install after trust, and
refusals for a flow-scoped caller and a consumer that requires an install card.
The successful trust replies replace only the randomly assigned grant ID with
`pg_<generated>`; the test verifies the exact same actual ID on replay.

To regenerate the samples from the worktree root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_app_install_records_match_published_files
```
