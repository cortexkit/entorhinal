# Catalog compact flow views v1.1

These are bare replies from Basal's real `catalog_consumer.check` handler,
recorded as pretty-printed JSON with a final newline. All packages, scripts,
and manifests are synthetic. The v1 samples are unchanged.

- `persona-mixed.json`: a child persona adds one flow and includes two flows
  already installed for its parent. All three are in `flows`, in request
  order. Only the added flow contributes an install review section and facts.
- `present-bytes-refused.json`: a package marked `present` has the installed
  name and version but a different script. The whole check is refused, even
  though the request also contains a valid added flow.
- `all-present.json`: both requested flows are installed with the exact bytes
  sent. The reply has their flow views, an empty `card_section`, and empty
  `card_facts`.

`SHA256SUMS` covers this README and all three JSON replies. Verify it with:

```sh
(cd test-vectors/catalog-flow-view-v1.1 && shasum -a 256 -c SHA256SUMS)
```

The focused tests compare fresh handler replies byte-for-byte with these files
and verify their checksums:

```sh
cargo test --locked -p basal-module --lib catalog_flow_view_present_
```

To regenerate into a scratch directory, then review and copy the recorded files:

```sh
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-view-v1.1 \
  cargo test --locked -p basal-module --lib catalog_flow_view_present_
```
