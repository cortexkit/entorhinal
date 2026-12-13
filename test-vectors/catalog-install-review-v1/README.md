# Compact catalog install reviews

`compact-flow.json` captures the real `catalog.install_target_set` handler:
an initial single-flow review, Approve returning `review_changed` after only
the structured flow changes, and a review with extra access rows for web and
secrets. The consumer replies are stand-ins; these samples will be re-recorded
from Automations' real replies when available.

The test normalizes randomly assigned review IDs, not the review digests.
Run `catalog_install_compact_flow_review_vectors` to compare the capture with
the handler. To regenerate from the worktree root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_install_compact_flow_review_vectors
(cd test-vectors/catalog-install-review-v1 && shasum -a 256 README.md *.json > SHA256SUMS)
```
