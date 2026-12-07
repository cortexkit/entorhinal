# Catalog install-card picks v1 served samples

`records.json` is recorded by `catalog_card_picks_served_vectors_match_published_files`
using the real catalog install tool and `catalog.card_status` handler with a scratch
store and an in-tree Cingulate. The test uses Prefrontal's vendored `card-picks.json`
for the picks, digest, valid and invalid selections, and expected approved status.
The scratch registry uses a fixed signed fixture package instead of the pack's
real name and its consumer facts pass through unchanged.

- `card_request`: the request params captured at Cingulate, including the original
  picks, digest and `require_presence`.
- `approved`: a verified settlement returned by Cingulate and the install tool's
  reply bytes.
- `pick_invalid`, `presence_required`: requester settlements injected to bypass
  Cingulate's answer checks, and the resulting Entorhinal refusals. Neither
  settlement installs a package.
- `prefrontal`, `basal`: `catalog.card_status` request and reply bytes for the same
  approved card. Only the Prefrontal reply carries selections.

Regenerate from the repository root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_card_picks_served_vectors_match_published_files
```

`SHA256SUMS` pins the generated records and this README.
