# Catalog install-card picks v1 served samples

`records.json` is recorded by `catalog_card_picks_served_vectors_match_published_files`
using the real catalog install tool and `catalog.card_status` handler with a scratch
store and an in-tree Cingulate. The test uses Prefrontal's vendored `card-picks.json`
for the picks, digest, valid and invalid selections, and approved status before
the addition of `picks_digest` to status replies.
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
  approved card. Only the Prefrontal reply carries `picks_digest` and `selections`.
- `prefrontal_expired`, `prefrontal_declined`, `prefrontal_pending`: status replies
  carry the original stored `picks_digest` and omit `selections`. The expired case
  uses a settlement whose digest does not match the card.

Regenerate from the repository root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_card_picks_served_vectors_match_published_files
(cd test-vectors/catalog-card-picks-v1 && shasum -a 256 README.md records.json > SHA256SUMS)
```

## Fleet install proposal

`applies-to.json` captures the `consent.request` bytes from an agent's install
proposal when Cingulate advertises `card-applies-to/v1`, with the random
`connect_ref` replaced by 32 zeros for reproducibility. The same test also files
the proposal against a Cingulate that does not advertise the capability and
checks that only `applies_to` differs after replacing `connect_ref`.

Regenerate the added sample and the checksums from the repository root:

```sh
ENTO_WRITE_SERVED_VECTORS=1 cargo test --workspace --all-targets --locked -- catalog_install_tool_card_applies_to_requires_cingulate_capability
(cd test-vectors/catalog-card-picks-v1 && shasum -a 256 README.md records.json applies-to.json > SHA256SUMS)
```

`SHA256SUMS` pins the generated records and this README.
